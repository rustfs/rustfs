#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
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
"""Local two-site replication lab: manages two rustfs processes and pairs them.

Standalone replacement for the "Site Replication: A + B" compound in
.vscode/launch.json — it spawns site A (:9000) and site B (:9020) from
target/debug/rustfs, waits for both to come up, then calls the admin API to
configure site replication (idempotent: skipped when the pair already exists).
The default management ports are 9001 and 9021, independent of the S3 ports.
Management uses Admin V5. Only the historical diverge fixture exercises the
legacy partial removal and rejoin protocol.

Usage:
    ./scripts/test/site_replication_smoke.py            # up: start both + pair
    ./scripts/test/site_replication_smoke.py status     # process + pair status
    ./scripts/test/site_replication_smoke.py smoke      # bidirectional object check
    ./scripts/test/site_replication_smoke.py rotate     # svc-account rotation regression
    ./scripts/test/site_replication_smoke.py diverge    # rustfs/rustfs#5963 regression
    ./scripts/test/site_replication_smoke.py logs       # tail both server logs
    ./scripts/test/site_replication_smoke.py down       # stop both processes
    ./scripts/test/site_replication_smoke.py clean      # down + wipe site data

State lives under target/: volumes in target/volume/site-{a,b}/test{1..4},
logs and pidfiles in target/logs/site-{a,b}. Build the server first with
`cargo build --bin rustfs`. Requests are SigV4-signed the same way as
crates/e2e_test (service "s3", region "us-east-1"). Admin bodies are signed.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import hmac
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
ADMIN_PREFIX = "/rustfs/admin/v5"
REGION = "us-east-1"
SERVICE = "s3"
UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD"
STOP_GRACE_SECONDS = 10.0


@dataclass
class Site:
    name: str
    port: int
    console_port: int
    access_key: str
    secret_key: str

    @property
    def endpoint(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def admin_endpoint(self) -> str:
        return f"http://127.0.0.1:{self.console_port}"

    @property
    def volume_dir(self) -> Path:
        return REPO_ROOT / "target" / "volume" / self.name

    @property
    def log_dir(self) -> Path:
        return REPO_ROOT / "target" / "logs" / self.name

    @property
    def stdout_log(self) -> Path:
        return self.log_dir / "stdout.log"

    @property
    def pid_file(self) -> Path:
        return self.log_dir / "rustfs.pid"


# ---------------------------------------------------------------------------
# SigV4 signing (stdlib only)
# ---------------------------------------------------------------------------


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def _uri_encode(value: str, encode_slash: bool) -> str:
    safe = "-._~" + ("" if encode_slash else "/")
    return urllib.parse.quote(value, safe=safe)


def _canonical_query(query: str) -> str:
    if not query:
        return ""
    pairs = urllib.parse.parse_qsl(query, keep_blank_values=True)
    encoded = sorted((_uri_encode(k, True), _uri_encode(v, True)) for k, v in pairs)
    return "&".join(f"{k}={v}" for k, v in encoded)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


LOCAL_HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def signed_request(
    site: Site,
    method: str,
    path: str,
    query: str = "",
    body: bytes | None = None,
    content_type: str | None = None,
    timeout: float = 15.0,
    *,
    management: bool = False,
) -> tuple[int, bytes]:
    """Send a SigV4-signed request; returns (status_code, body_bytes)."""
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    origin = site.admin_endpoint if management else site.endpoint
    payload_hash = hashlib.sha256(body or b"").hexdigest() if management else UNSIGNED_PAYLOAD
    headers = {
        "host": urllib.parse.urlsplit(origin).netloc,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if content_type:
        headers["content-type"] = content_type

    signed_names = ";".join(sorted(headers))
    canonical_headers = "".join(f"{k}:{headers[k].strip()}\n" for k in sorted(headers))
    canonical_request = "\n".join(
        [
            method,
            _uri_encode(path, False),
            _canonical_query(query),
            canonical_headers,
            signed_names,
            payload_hash,
        ]
    )

    scope = f"{date_stamp}/{REGION}/{SERVICE}/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode()).hexdigest(),
        ]
    )
    key = _hmac(_hmac(_hmac(_hmac(f"AWS4{site.secret_key}".encode(), date_stamp), REGION), SERVICE), "aws4_request")
    signature = hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()
    headers["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={site.access_key}/{scope}, SignedHeaders={signed_names}, Signature={signature}"
    )

    # V5 custom verbs use a literal colon on the wire and %3A in the signed URI.
    url = origin + urllib.parse.quote(path, safe="/-._~:" if management else "/-._~")
    if query:
        url += f"?{query}"
    request = urllib.request.Request(url, data=body, method=method)
    for name, value in headers.items():
        if name != "host":
            request.add_header(name, value)
    try:
        with LOCAL_HTTP.open(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as err:
        with err:
            return err.code, err.read()


def admin(site: Site, method: str, subpath: str, query: str = "", payload: object | None = None) -> tuple[int, bytes]:
    body = None
    content_type = None
    if payload is not None:
        body = json.dumps(payload).encode()
        content_type = "application/json"
    return signed_request(site, method, f"{ADMIN_PREFIX}/{subpath}", query, body, content_type, management=True)


# ---------------------------------------------------------------------------
# Process management
# ---------------------------------------------------------------------------


def read_pid(site: Site) -> int | None:
    try:
        pid = int(site.pid_file.read_text().strip())
    except (FileNotFoundError, ValueError):
        return None
    try:
        os.kill(pid, 0)
    except (ProcessLookupError, PermissionError):
        site.pid_file.unlink(missing_ok=True)
        return None
    return pid


def port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def start_site(site: Site, binary: Path, console: bool) -> None:
    if (pid := read_pid(site)) is not None:
        print(f"[ok] {site.name} already running (pid {pid}, {site.endpoint})")
        return
    for port in (site.port, site.console_port):
        if port_in_use(port):
            raise SystemExit(
                f"[fail] port {port} is in use but not managed by this script; "
                f"stop the other process first (lsof -iTCP:{port} -sTCP:LISTEN)"
            )

    for index in range(1, 5):
        (site.volume_dir / f"test{index}").mkdir(parents=True, exist_ok=True)
    site.log_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env.setdefault("RUST_LOG", "rustfs=info,ecstore=warn,s3s=warn,iam=info")
    env.update(
        {
            "RUSTFS_ACCESS_KEY": site.access_key,
            "RUSTFS_SECRET_KEY": site.secret_key,
            "RUSTFS_VOLUMES": f"./target/volume/{site.name}/test{{1...4}}",
            "RUSTFS_ADDRESS": f"127.0.0.1:{site.port}",
            "RUSTFS_SERVER_DOMAINS": f"127.0.0.1:{site.port}",
            "RUSTFS_CONSOLE_ENABLE": "true" if console else "false",
            "RUSTFS_CONSOLE_ADDRESS": f"127.0.0.1:{site.console_port}",
            "RUSTFS_OBS_LOG_DIRECTORY": f"./target/logs/{site.name}",
            "RUSTFS_UNSAFE_BYPASS_DISK_CHECK": "true",
            "RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET": "true",
            # Let a locally running console dev server (pnpm dev) reach the S3/admin API.
            "RUSTFS_CORS_ALLOWED_ORIGINS": "http://localhost:3000,http://127.0.0.1:3000",
        }
    )

    env["RUSTFS_ADMIN_LEGACY_ON_S3"] = "false"

    with site.stdout_log.open("ab") as log:
        process = subprocess.Popen(
            [str(binary)],
            cwd=REPO_ROOT,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    site.pid_file.write_text(f"{process.pid}\n")
    print(f"[ok] started {site.name} (pid {process.pid}, {site.endpoint}, log {site.stdout_log.relative_to(REPO_ROOT)})")


def stop_site(site: Site) -> None:
    pid = read_pid(site)
    if pid is None:
        print(f"[ok] {site.name} not running")
        return
    os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + STOP_GRACE_SECONDS
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.2)
    else:
        print(f"[warn] {site.name} (pid {pid}) ignored SIGTERM, sending SIGKILL")
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    site.pid_file.unlink(missing_ok=True)
    print(f"[ok] stopped {site.name} (pid {pid})")


def wait_ready(sites: list[Site], timeout: float) -> None:
    deadline = time.monotonic() + timeout
    for site in sites:
        while True:
            if read_pid(site) is None:
                raise SystemExit(f"[fail] {site.name} exited during startup; check {site.stdout_log.relative_to(REPO_ROOT)}")
            try:
                with LOCAL_HTTP.open(f"{site.admin_endpoint}/health/ready", timeout=3.0) as response:
                    ready = response.status == 200
                if ready and signed_request(site, "GET", "/", timeout=3.0)[0] == 200:
                    print(f"[ok] {site.name} is ready at {site.endpoint} (admin {site.admin_endpoint})")
                    break
            except (urllib.error.URLError, OSError, TimeoutError):
                pass
            if time.monotonic() > deadline:
                raise SystemExit(f"[fail] {site.name} ({site.endpoint}) not ready within {timeout:.0f}s")
            time.sleep(1.0)


# ---------------------------------------------------------------------------
# Site replication
# ---------------------------------------------------------------------------


def pair_state(site: Site) -> dict:
    status, body = admin(site, "GET", "siteReplication")
    if status != 200:
        raise SystemExit(f"[fail] {site.name} siteReplication: HTTP {status}")
    info = json.loads(body)
    if info.get("name") != "siteReplication" or not info.get("etag") or not isinstance(info.get("enabled"), bool):
        raise SystemExit(f"[fail] {site.name} returned invalid site replication state")
    return info


def ensure_pair(site_a: Site, site_b: Site) -> None:
    info = pair_state(site_a)
    if info["enabled"]:
        check_pair(info, site_a, site_b)
        endpoints = ", ".join(peer["s3Endpoint"] for peer in info["sites"])
        print(f"[ok] site replication already configured ({endpoints})")
        return

    add_pair(site_a, site_b)


def register_endpoints(sites: tuple[Site, Site]) -> None:
    """Register each S3/admin pair on both owners before adding sites."""
    deployments = {}
    for site in sites:
        status, body = admin(site, "GET", "cluster")
        if status != 200:
            raise SystemExit(f"[fail] {site.name} peer state: HTTP {status}")
        try:
            deployment_id = uuid.UUID(json.loads(body)["deploymentId"])
        except (ValueError, KeyError, AttributeError, TypeError):
            raise SystemExit(f"[fail] {site.name} did not provide a deployment ID") from None
        if str(deployment_id) in deployments or not deployment_id.int:
            raise SystemExit("[fail] expected two distinct, non-empty deployment IDs")
        deployments[str(deployment_id)] = site

    path = "siteReplication/adminEndpoint"
    missing = []
    for owner in sites:
        for deployment_id, peer in deployments.items():
            status, body = admin(owner, "GET", path, f"deploymentId={deployment_id}")
            if status == 404:
                try:
                    error = json.loads(body)["error"]
                    if error["details"][0]["reason"] == "SITE_ADMIN_ENDPOINT_NOT_FOUND":
                        missing.append((owner, deployment_id, peer))
                        continue
                except (ValueError, KeyError, IndexError, TypeError):
                    pass
            if status != 200:
                raise SystemExit(f"[fail] {owner.name} lookup for {peer.name}: HTTP {status}")
            binding = json.loads(body)
            if (
                binding.get("deploymentId") != deployment_id
                or binding.get("dataEndpoint") != peer.endpoint
                or binding.get("adminEndpoint") != peer.admin_endpoint
                or type(binding.get("revision")) is not int
                or binding["revision"] < 1
            ):
                raise SystemExit(f"[fail] {owner.name} has a conflicting registration for {peer.name}")

    for owner, deployment_id, peer in missing:
        payload = {
            "dataEndpoint": peer.endpoint,
            "adminEndpoint": peer.admin_endpoint,
            "accessKey": peer.access_key,
            "secretKey": peer.secret_key,
            "expectedDeploymentId": deployment_id,
            "expectedRevision": 0,
        }
        status, body = admin(owner, "PUT", path, payload=payload)
        if status != 200 or json.loads(body) != {"deploymentId": deployment_id, "revision": 1}:
            raise SystemExit(f"[fail] {owner.name} registering {peer.name}: HTTP {status}")


def check_pair(info: dict, site_a: Site, site_b: Site) -> None:
    endpoints = {(p["s3Endpoint"], p.get("adminEndpoint")) for p in info["sites"]}
    if len(info["sites"]) != 2 or endpoints != {(s.endpoint, s.admin_endpoint) for s in (site_a, site_b)}:
        raise SystemExit("[fail] site topology does not match the two lab sites")


def site_change(site: Site, action: str, payload: dict) -> dict:
    request_id = str(uuid.uuid4())
    payload = dict(payload, requestId=request_id)
    prefix = {
        "addSites": "add-replication-sites",
        "rotateServiceAccount": "rotate-site-service-account",
        "removeSites": "validate-remove-replication-sites" if payload.get("validateOnly") else "remove-replication-sites",
    }[action]
    operation = f"operations/{prefix}-{request_id}"
    try:
        status, body = admin(site, "POST", f"siteReplication:{action}", payload=payload)
    except (OSError, http.client.HTTPException):
        status, body = 503, b""
    # A lost response never authorizes another topology mutation. Only the
    # original operation can confirm the result. Previews have no saved receipt.
    if status >= 500 and not payload.get("validateOnly"):
        print(f"[..] checking {operation} after an uncertain response")
        status, body = admin(site, "GET", operation)
    if status != 200:
        raise SystemExit(f"[fail] {action}: HTTP {status}, request {request_id}")
    result = json.loads(body)
    if (result.get("name") != operation or result.get("done") is not True or "error" in result
            or result.get("metadata", {}).get("state") != "SUCCEEDED" or not isinstance(result.get("response"), dict)):
        raise SystemExit(f"[fail] {operation} did not return a successful receipt")
    return result["response"]


def add_pair(site_a: Site, site_b: Site) -> None:
    register_endpoints((site_a, site_b))
    peers = [
        {"displayName": s.name, "s3Endpoint": s.endpoint, "adminEndpoint": s.admin_endpoint,
         "credentials": {"accessKey": s.access_key, "secretKey": s.secret_key}}
        for s in (site_a, site_b)
    ]
    result = site_change(site_a, "addSites", {"sites": peers, "etag": pair_state(site_a)["etag"]})
    if result.get("enabled") is not True:
        raise SystemExit("[fail] site replication was not enabled")
    check_pair(result, site_a, site_b)
    print("[ok] site replication configured")


def remove_pair(site: Site, peer: Site) -> None:
    info = pair_state(site)
    check_pair(info, site, peer)
    remote = next(p["name"] for p in info["sites"] if p["s3Endpoint"] == peer.endpoint)
    selection = {"sites": [remote], "etag": info["etag"]}
    preview = site_change(site, "removeSites", dict(selection, validateOnly=True))
    if (preview.get("etag") != info["etag"] or preview.get("sites") != info["sites"]
            or preview.get("removalProtocol") != "DURABLE_ALL_PEERS_V2" or not preview.get("planId")):
        raise SystemExit("[fail] site removal preview did not match the selected topology")
    result = site_change(site, "removeSites", dict(selection, planId=preview["planId"], validateOnly=False))
    if result.get("enabled") is not False or result.get("removalProtocol") != "DURABLE_ALL_PEERS_V2":
        raise SystemExit("[fail] site replication removal was not confirmed")
    print("[ok] site replication removed")


# ---------------------------------------------------------------------------
# Smoke test
# ---------------------------------------------------------------------------


def put_object(site: Site, bucket: str, key: str, data: bytes) -> None:
    status, body = signed_request(site, "PUT", f"/{bucket}/{key}", body=data, content_type="application/octet-stream")
    if status != 200:
        raise SystemExit(f"[fail] PUT {site.name}/{bucket}/{key}: HTTP {status} {body.decode(errors='replace')}")


def wait_object(site: Site, bucket: str, key: str, expected: bytes, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last = "no response yet"
    while time.monotonic() < deadline:
        status, body = signed_request(site, "GET", f"/{bucket}/{key}")
        if status == 200 and body == expected:
            print(f"[ok] {key} replicated to {site.name}")
            return
        last = f"HTTP {status}" if status != 200 else "body mismatch"
        time.sleep(1.0)
    raise SystemExit(f"[fail] {key} did not appear on {site.name} within {timeout:.0f}s (last: {last})")


def smoke(site_a: Site, site_b: Site, timeout: float) -> None:
    bucket = f"sr-smoke-{uuid.uuid4().hex[:8]}"
    status, body = signed_request(site_a, "PUT", f"/{bucket}")
    if status != 200:
        raise SystemExit(f"[fail] create bucket {bucket} on {site_a.name}: HTTP {status} {body.decode(errors='replace')}")
    print(f"[ok] created bucket {bucket} on {site_a.name}")

    # Bucket creation itself must replicate before objects can flow.
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, _ = signed_request(site_b, "GET", f"/{bucket}", query="location=")
        if status == 200:
            print(f"[ok] bucket {bucket} replicated to {site_b.name}")
            break
        time.sleep(1.0)
    else:
        raise SystemExit(f"[fail] bucket {bucket} did not replicate to {site_b.name} within {timeout:.0f}s")

    payload_a_to_b = f"hello from {site_a.name} {uuid.uuid4()}".encode()
    put_object(site_a, bucket, "from-a.txt", payload_a_to_b)
    wait_object(site_b, bucket, "from-a.txt", payload_a_to_b, timeout)

    payload_b_to_a = f"hello from {site_b.name} {uuid.uuid4()}".encode()
    put_object(site_b, bucket, "from-b.txt", payload_b_to_a)
    wait_object(site_a, bucket, "from-b.txt", payload_b_to_a, timeout)

    print(f"[ok] bidirectional replication verified via bucket {bucket}")


# ---------------------------------------------------------------------------
# Service-account rotation regression
# ---------------------------------------------------------------------------


def rotation_settled(site: Site) -> bool:
    status, body = admin(site, "GET", "siteReplication", "view=HEALTH")
    if status != 200:
        return False
    peers = json.loads(body).get("health", {}).get("peers", [])
    if len(peers) != 2 or any(peer["state"] != "REACHABLE" for peer in peers):
        return False
    # Reachable peers can still have a pending rotation or endpoint refresh.
    # The read-only removal preflight reports TOPOLOGY_CHANGED until both clear.
    path = "siteReplication/removalCapabilities"
    status, body = admin(site, "GET", path)
    if status != 200:
        return False
    readiness = json.loads(body)
    return readiness.get("name") == path and readiness.get("supported") is True and not readiness.get("blockers")


def rotate(site_a: Site, site_b: Site, timeout: float) -> None:
    """Rotate the site-replicator service account and assert nothing wedges.

    A wedged rotation is the nastiest failure mode this lab can produce: the
    rotating site installs the new secret locally before the peers learn it,
    so a failed join push kills BOTH replication directions at once. A single
    rotate call must therefore complete the hand-over, clear pendingOperation
    on every site, and leave replication flowing.
    """
    ensure_pair(site_a, site_b)

    info = pair_state(site_a)
    check_pair(info, site_a, site_b)
    result = site_change(site_a, "rotateServiceAccount", {
        "etag": info["etag"], "sites": [peer["name"] for peer in info["sites"]],
    })
    if result.get("state") != "ROTATED":
        raise SystemExit("[fail] rotation did not complete in one call")

    for site in (site_a, site_b):
        wait_for(
            f"{site.name} has an unsettled rotation or unreachable peers",
            lambda site=site: rotation_settled(site),
            timeout,
        )
    print("[ok] rotation settled on both sites")

    smoke(site_a, site_b, timeout)
    print("[ok] rotation regression passed")


# ---------------------------------------------------------------------------
# Divergence regression (rustfs/rustfs#5963)
# ---------------------------------------------------------------------------


def wait_for(description: str, probe, timeout: float):
    """Poll `probe` until it returns a truthy value; return it. SystemExit on timeout."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            result = probe()
        except (urllib.error.URLError, OSError, TimeoutError, SystemExit) as err:
            last = err
            result = None
        if result:
            return result
        time.sleep(1.0)
    raise SystemExit(f"[fail] {description} within {timeout:.0f}s (last: {last})")


def diverge(site_a: Site, site_b: Site, binary: Path, console: bool, timeout: float) -> None:
    """Reproduce rustfs/rustfs#5963 end to end and assert the cluster recovers.

    Before the fix, step 7 left site-b rejecting every peer bucket-op forever:
    `pending_remove` gates `SRPeerBucketOpsHandler` ahead of `enabled()`, and a
    join never cleared it — so a *successful* re-add produced a cluster that
    reported Enabled/2-sites on both sides while replication stayed dead.
    """
    ensure_pair(site_a, site_b)

    # 1. Take site-a down so it cannot be told about the removal.
    print("[..] step 1: stopping site-a so it cannot be notified")
    stop_site(site_a)

    # 2. Remove from site-b. The local teardown commits either way, but the
    #    response must NOT claim unqualified success (P2-5).
    print("[..] step 2: removing site replication from site-b while site-a is down")
    # This regression needs the legacy partial teardown. V5 intentionally
    # refuses an offline participant and cannot construct this historical state.
    def historical(site, method, action, payload=None, query=""):
        code, raw = signed_request(
            site, method, f"/rustfs/admin/v3/site-replication/{action}", query,
            json.dumps(payload).encode() if payload is not None else None,
            "application/json" if payload is not None else None, management=True,
        )
        if code != 200:
            raise SystemExit(f"[fail] historical {action}: HTTP {code}")
        return json.loads(raw)

    status = historical(site_b, "PUT", "remove", {"all": True})
    if not status.get("errorDetail"):
        raise SystemExit(f"[fail] remove hid the unreachable peer; expected errorDetail: {json.dumps(status)}")
    if status.get("status") == "Requested site(s) were removed from cluster replication successfully.":
        raise SystemExit(f"[fail] remove reported unqualified success despite an unnotified peer: {json.dumps(status)}")
    print(f"[ok] remove reported a partial result: status={status.get('status')!r}")

    # 3. The wedged removal must be visible on `info`, not just in status --json (P1-4).
    info_b = historical(site_b, "GET", "info")
    pending = info_b.get("pendingOperation")
    if not pending or pending.get("operation") != "remove":
        raise SystemExit(f"[fail] site-b hides the wedged removal in `info`: {json.dumps(info_b, indent=2)}")
    print(f"[ok] site-b reports the wedged removal: pendingPeers={pending.get('pendingPeers')}")

    # 4. Bring site-a back. It still believes in a healthy 2-site cluster.
    print("[..] step 4: restarting site-a")
    start_site(site_a, binary, console)
    wait_ready([site_a], timeout)
    info_a = pair_state(site_a)
    if not info_a.get("enabled"):
        raise SystemExit(f"[fail] site-a lost its own state: {json.dumps(info_a, indent=2)}")
    print("[ok] site-a still reports an enabled cluster (the divergence)")

    # 5. A bucket created on site-a cannot reach site-b. The failure must become
    #    visible on the SOURCE, which used to report a perfectly healthy cluster.
    bucket = f"sr-diverge-{uuid.uuid4().hex[:8]}"
    sig_status, body = signed_request(site_a, "PUT", f"/{bucket}")
    if sig_status != 200:
        raise SystemExit(f"[fail] create bucket {bucket} on site-a: HTTP {sig_status} {body.decode(errors='replace')}")
    print(f"[ok] created {bucket} on site-a (locally succeeds, peer push is rejected)")

    stats = wait_for(
        "site-a did not surface the failing peer deliveries in `info`",
        lambda: historical(site_a, "GET", "info").get("retryStats"),
        timeout,
    )
    print(f"[ok] site-a reports failing deliveries: pending={stats.get('pending')} failed={stats.get('failed')} "
          f"lastError={stats.get('lastError')!r}")

    # 6. Re-add. This is the operator's natural recovery move.
    print("[..] step 6: re-adding the pair from site-a")
    # A V5 add requires a new remote deployment, unlike a legacy rejoin.
    peers = [
        {"name": s.name, "endpoints": s.endpoint, "accessKey": s.access_key, "secretKey": s.secret_key}
        for s in (site_a, site_b)
    ]
    if historical(site_a, "PUT", "add", peers, "replicateILMExpiry=false").get("success") is not True:
        raise SystemExit("[fail] historical rejoin did not succeed")

    # 7. The join must have cleared site-b's pending_remove (P0-1). Without the
    #    fix this assertion is exactly what fails while everything above passes.
    info_b = historical(site_b, "GET", "info")
    if info_b.get("pendingOperation"):
        raise SystemExit(
            "[fail] the join did not clear site-b's wedged removal; peer bucket-ops stay rejected forever: "
            f"{json.dumps(info_b, indent=2)}"
        )
    if not info_b.get("enabled"):
        raise SystemExit(f"[fail] site-b did not rejoin: {json.dumps(info_b, indent=2)}")
    print("[ok] site-b cleared the wedged removal and rejoined")

    # 8. The symptom the issue actually reported: replication works again.
    print("[..] step 8: verifying replication actually flows again")
    smoke(site_a, site_b, timeout)
    print("[ok] rustfs/rustfs#5963 regression passed")


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def cmd_up(sites: list[Site], binary: Path, console: bool, timeout: float) -> None:
    if not binary.is_file():
        raise SystemExit(f"[fail] {binary} not found; build it first: cargo build --bin rustfs")
    for site in sites:
        start_site(site, binary, console)
    wait_ready(sites, timeout)
    ensure_pair(sites[0], sites[1])
    print("[ok] lab is up:")
    for site in sites:
        print(f"      {site.name}: {site.endpoint}  (admin {site.admin_endpoint})")


def cmd_status(sites: list[Site]) -> None:
    any_up = False
    for site in sites:
        pid = read_pid(site)
        if pid is not None:
            any_up = True
            print(f"[ok] {site.name}: running (pid {pid}, {site.endpoint})")
        else:
            print(f"[--] {site.name}: stopped")
    if not any_up:
        return
    try:
        info = pair_state(sites[0])
    except SystemExit as err:
        print(err)
        return
    if info.get("enabled"):
        print(f"[ok] site replication enabled, peers: {', '.join(p['s3Endpoint'] for p in info.get('sites', []))}")
    else:
        print("[--] site replication not configured")


def cmd_logs(sites: list[Site], lines: int) -> None:
    for site in sites:
        print(f"===== {site.name} ({site.stdout_log.relative_to(REPO_ROOT)}) =====")
        try:
            content = site.stdout_log.read_text(errors="replace").splitlines()
        except FileNotFoundError:
            print("(no log yet)")
            continue
        for line in content[-lines:]:
            print(line)


def cmd_clean(sites: list[Site]) -> None:
    for site in sites:
        stop_site(site)
    for site in sites:
        if site.volume_dir.exists():
            shutil.rmtree(site.volume_dir)
            print(f"[ok] wiped {site.volume_dir.relative_to(REPO_ROOT)}")
    print("[ok] clean; next `up` starts a fresh pair")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "command",
        nargs="?",
        default="up",
        choices=["up", "down", "restart", "status", "logs", "smoke", "rotate", "diverge", "info", "remove", "clean"],
    )
    parser.add_argument("--port-a", type=int, default=9000, help="site A S3 port (default: %(default)s)")
    parser.add_argument("--port-b", type=int, default=9020, help="site B S3 port (default: %(default)s)")
    parser.add_argument("--admin-port-a", type=int, default=9001, help="site A management/UI port (default: %(default)s)")
    parser.add_argument("--admin-port-b", type=int, default=9021, help="site B management/UI port (default: %(default)s)")
    parser.add_argument("--access-key", default="rustfsadmin")
    parser.add_argument("--secret-key", default="rustfsadmin")
    parser.add_argument("--binary", type=Path, default=REPO_ROOT / "target" / "debug" / "rustfs")
    parser.add_argument("--console", action="store_true", help="also serve the web console on the management ports")
    parser.add_argument("--timeout", type=float, default=60.0, help="per-step wait timeout in seconds")
    parser.add_argument("--lines", type=int, default=30, help="log lines per site for `logs`")
    args = parser.parse_args()

    ports = (args.port_a, args.port_b, args.admin_port_a, args.admin_port_b)
    if any(not 1 <= port <= 65535 for port in ports) or len(set(ports)) != len(ports):
        parser.error("S3 and management/UI ports must be distinct and in the range 1..65535")
    site_a = Site("site-a", args.port_a, args.admin_port_a, args.access_key, args.secret_key)
    site_b = Site("site-b", args.port_b, args.admin_port_b, args.access_key, args.secret_key)
    sites = [site_a, site_b]

    if args.command == "up":
        cmd_up(sites, args.binary, args.console, args.timeout)
    elif args.command == "down":
        for site in sites:
            stop_site(site)
    elif args.command == "restart":
        for site in sites:
            stop_site(site)
        cmd_up(sites, args.binary, args.console, args.timeout)
    elif args.command == "status":
        cmd_status(sites)
    elif args.command == "logs":
        cmd_logs(sites, args.lines)
    elif args.command == "smoke":
        smoke(site_a, site_b, args.timeout)
    elif args.command == "rotate":
        rotate(site_a, site_b, args.timeout)
    elif args.command == "diverge":
        diverge(site_a, site_b, args.binary, args.console, args.timeout)
    elif args.command == "info":
        print(json.dumps(pair_state(site_a), indent=2, ensure_ascii=False))
    elif args.command == "remove":
        remove_pair(site_a, site_b)
    elif args.command == "clean":
        cmd_clean(sites)


if __name__ == "__main__":
    main()
