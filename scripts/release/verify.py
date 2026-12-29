#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Run release checks against the archived executable, never a rebuilt server."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import hashlib
import hmac
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.error
from urllib.parse import urlsplit
import urllib.request
import zipfile

import candidate as c

TRIPLES = {
    "linux-x86_64-musl": "x86_64-unknown-linux-musl", "linux-aarch64-musl": "aarch64-unknown-linux-musl",
    "linux-x86_64-gnu": "x86_64-unknown-linux-gnu", "linux-aarch64-gnu": "aarch64-unknown-linux-gnu",
    "macos-aarch64": "aarch64-apple-darwin", "windows-x86_64": "x86_64-pc-windows-msvc",
}
UPGRADES = {
    "direct-upgrade": "direct_upgrade_from_previous_release_preserves_object_contracts",
    "mixed-version-upgrade": "rolling_upgrade_from_previous_release_preserves_mixed_version_contracts",
    "bucket-config-upgrade": "direct_upgrade_from_previous_release_preserves_bucket_configuration",
    "bucket-config-rollback": "rollback_to_previous_release_reads_current_bucket_metadata",
    "multipart-layout-upgrade": "direct_upgrade_from_previous_release_preserves_multipart_layouts",
    "multipart-layout-baseline": "previous_release_baseline_replicates_multipart_layouts",
}
MACOS_ALLOWED_DYLIB_PREFIXES = ("/usr/lib/", "/System/Library/")
CONSOLE_PERMISSIONS_CHECK_ID = "console-smoke"
CONSOLE_PERMISSIONS_ACTION = "s3:ListAllMyBuckets"
CONSOLE_PERMISSIONS_DEFAULT_BUCKET = "console-contract-probe"


def console_permissions_checks(bucket=CONSOLE_PERMISSIONS_DEFAULT_BUCKET):
    return [
        {"id": CONSOLE_PERMISSIONS_CHECK_ID, "action": CONSOLE_PERMISSIONS_ACTION},
        {"id": "bucket-policy-put", "action": "s3:PutBucketPolicy", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "bucket-policy-delete", "action": "s3:DeleteBucketPolicy", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "bucket-encryption", "action": "s3:PutBucketEncryption", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "bucket-cors-aws", "action": "s3:PutBucketCORS", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "bucket-cors", "action": "s3:PutBucketCors", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "bucket-tagging", "action": "s3:PutBucketTagging", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "bucket-versioning", "action": "s3:PutBucketVersioning", "bucket": bucket, "authType": "REST-HEADER"},
        {"id": "bucket-quota", "action": "admin:SetBucketQuota"},
        {
            "id": "bucket-object-lock",
            "action": "s3:PutBucketObjectLockConfiguration",
            "bucket": bucket,
            "authType": "REST-HEADER",
        },
    ]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def no_proxy_opener():
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())


def parse_macos_otool_output(output, binary=None):
    """Extract non-self shared library paths from `otool -L` output."""
    lines = [line for line in output.splitlines() if line.strip()]
    c.require(bool(lines), "otool -L produced no output")
    self_paths = set()
    if binary is not None:
        path = Path(binary)
        self_paths.add(str(path))
        self_paths.add(str(path.resolve()))
    headers = 0
    dependencies = []
    for line in lines:
        if not line[0].isspace():
            # `otool -L` exits 0 with "<path>: is not an object file" on non-Mach-O files.
            c.require(line.rstrip().endswith(":"), f"unexpected otool -L output: {line.strip()}")
            headers += 1
            continue
        c.require(headers > 0, f"otool -L dependency appeared before binary header: {line.strip()}")
        entry = re.split(r"\s+\(compatibility version\b", line.strip(), maxsplit=1)[0].strip()
        c.require(bool(entry), f"empty otool -L dependency line: {line!r}")
        if entry not in self_paths:
            dependencies.append(entry)
    c.require(headers > 0 and bool(dependencies), "otool -L found no Mach-O library dependencies")
    return dependencies


def check_macos_linkage_output(output, binary=None):
    dependencies = parse_macos_otool_output(output, binary=binary)
    disallowed = [
        dep for dep in dependencies
        if not (
            dep.startswith(MACOS_ALLOWED_DYLIB_PREFIXES)
            and not dep.endswith("/")
            and len(PurePosixPath(dep).parts) >= 4
            and ".." not in dep.split("/")
            and "." not in dep.split("/")
        )
    ]
    c.require(
        not disallowed,
        "macOS binary references disallowed non-system shared libraries: " + ", ".join(disallowed),
    )
    return dependencies


def parse_musl_readelf_output(output):
    """Extract DT_NEEDED shared library names from `readelf -d` output."""
    text = output.strip()
    c.require(bool(text), "readelf -d produced no output")
    no_dynamic = "There is no dynamic section in this file" in text
    has_dynamic = "Dynamic section at offset" in text or "DynamicSection [" in text
    c.require(no_dynamic or has_dynamic, f"unexpected readelf -d output: {text.splitlines()[0]}")
    needed = []
    for line in output.splitlines():
        match = re.match(r"^\s*0x[0-9a-f]+\s+\(?NEEDED\)?\s+(.*)$", line, re.IGNORECASE)
        if not match:
            continue
        detail = match.group(1).strip()
        bracket = re.search(r"\[([^\]]+)\]", detail)
        needed.append(bracket.group(1) if bracket else detail)
    return needed


def check_musl_readelf_output(output):
    needed = parse_musl_readelf_output(output)
    c.require(
        not needed,
        "musl binary has dynamic NEEDED shared library dependencies: " + ", ".join(needed),
    )
    return needed


def check_musl_ldd_output(output):
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    c.require(bool(lines), "ldd produced no output")
    if len(lines) == 1 and lines[0].lower() in ("statically linked", "not a dynamic executable"):
        return []
    raise ValueError("musl binary is not statically linked according to ldd: " + "; ".join(lines))


def verify_linkage(binary, target):
    """Enforce dynamic library linkage hygiene for targets requiring self-contained binaries."""
    env = {**os.environ, "LC_ALL": "C"}
    if target.startswith("macos-"):
        c.require(shutil.which("otool") is not None, "otool is required to verify macOS dynamic library linkage")
        result = subprocess.run(["otool", "-L", str(binary)], capture_output=True, text=True, env=env, timeout=60)
        c.require(
            result.returncode == 0,
            f"otool -L failed (exit {result.returncode}): {(result.stderr or result.stdout).strip()}",
        )
        check_macos_linkage_output(result.stdout, binary=binary)
        return f"== linkage (otool -L) ==\n{result.stdout.strip()}\n"
    if target.startswith("linux-") and target.endswith("-musl"):
        if shutil.which("readelf") is not None:
            result = subprocess.run(
                ["readelf", "-d", "--wide", str(binary)],
                capture_output=True, text=True, env=env, timeout=60,
            )
            c.require(
                result.returncode == 0,
                f"readelf -d failed (exit {result.returncode}): {(result.stderr or result.stdout).strip()}",
            )
            check_musl_readelf_output(result.stdout)
            return f"== linkage (readelf -d --wide) ==\n{result.stdout.strip()}\n"
        if shutil.which("ldd") is not None:
            with Path(binary).open("rb") as stream:
                c.require(stream.read(4) == b"\x7fELF", "musl artifact is not an ELF binary")
            result = subprocess.run(["ldd", str(binary)], capture_output=True, text=True, env=env, timeout=60)
            combined = "\n".join(part for part in (result.stdout.strip(), result.stderr.strip()) if part)
            c.require(result.returncode in (0, 1), f"ldd failed (exit {result.returncode}): {combined}")
            check_musl_ldd_output(combined)
            return f"== linkage (ldd) ==\n{combined}\n"
        raise ValueError("neither readelf nor ldd is available to verify musl static linkage")
    return ""


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def envelope(inputs, record, lane, case, logs, started, output):
    """Only called after the real check succeeds; logs remain part of the seal."""
    target = record["target"].split("-")
    platform = dict(zip(("os", "arch", "abi"), target))
    platform.setdefault("abi", "msvc" if platform["os"] == "windows" else "none")
    workflow = os.environ["GITHUB_WORKFLOW_REF"].split("@", 1)[0].rsplit("/", 1)[-1]
    c.require(workflow in ("release-candidate.yml", "release-complete.yml"), "untrusted verifier workflow")
    value = {
        "schema_version": 1, "evidence_profile": "release-candidate", "tier": "release",
        "run_id": inputs["candidate_id"], "run_attempt": 1, "plan_sha256": inputs["plan_sha256"],
        "lane": lane, "case_id": case, "product_commit": inputs["source_sha"],
        "harness_commit": inputs["workflow_sha"], "target_fingerprint": record["binary_sha256"],
        "platform": platform, "started_at": started, "finished_at": now(), "state": "pass",
        "reason_code": "CHECK_PASSED", "reason_class": "NOT_APPLICABLE",
        "artifact": {"archive_sha256": record["sha256"], "binary_sha256": record["binary_sha256"]},
        "evidence": [{"path": p.name, "sha256": c.file_digest(p), "size": p.stat().st_size} for p in logs],
        "workflow": {"repository": c.REPOSITORY, "workflow_id": workflow, "run_id": os.environ["GITHUB_RUN_ID"],
                     "run_attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]), "workflow_sha": os.environ["GITHUB_SHA"],
                     "status": "completed"},
    }
    c.write_json(output / f"{lane}-{record['target']}-{case}.json", value)


def unpack(archive, target, inputs, directory):
    record = c.archive_record(archive, target, inputs)
    name = "rustfs.exe" if target.startswith("windows") else "rustfs"
    with zipfile.ZipFile(archive) as package:
        package.extract(name, directory)
    binary = (Path(directory) / name).resolve()
    binary.chmod(0o755)
    return binary, record


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def signed_request(opener, endpoint, method, path, access, secret, body=b"", *, content_type=None, expected_statuses=(200, 204)):
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    date = timestamp[:8]
    host = urlsplit(endpoint).netloc or endpoint.removeprefix("http://")
    payload = hashlib.sha256(body).hexdigest()
    sign_headers = {
        "host": host,
        "x-amz-content-sha256": payload,
        "x-amz-date": timestamp,
    }
    request_headers = {
        "Host": host,
        "X-Amz-Content-Sha256": payload,
        "X-Amz-Date": timestamp,
    }
    if content_type is not None:
        sign_headers["content-type"] = content_type
        request_headers["Content-Type"] = content_type
    sorted_names = sorted(sign_headers)
    headers = "".join(f"{name}:{sign_headers[name]}\n" for name in sorted_names)
    signed = ";".join(sorted_names)
    canonical = f"{method}\n{path}\n\n{headers}\n{signed}\n{payload}"
    scope = f"{date}/us-east-1/s3/aws4_request"
    to_sign = f"AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    key = ("AWS4" + secret).encode()
    for part in (date, "us-east-1", "s3", "aws4_request"):
        key = hmac.digest(key, part.encode(), "sha256")
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    request_headers["Authorization"] = f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, Signature={signature}"
    request = urllib.request.Request(
        endpoint + path,
        data=body if method in ("PUT", "POST") else None,
        method=method,
        headers=request_headers,
    )
    try:
        with opener.open(request, timeout=10) as response:
            status = response.status
            response_content_type = response.headers.get("Content-Type", "")
            data = response.read(1024 * 1024)
    except urllib.error.HTTPError as error:
        raise ValueError(f"{method} {path} returned HTTP {error.code} ({error.reason})") from None
    c.require(status in expected_statuses, f"{method} {path} returned unexpected HTTP {status}")
    return status, response_content_type, data


def s3_request(opener, endpoint, method, path, access, secret, body=b""):
    _, _, data = signed_request(opener, endpoint, method, path, access, secret, body)
    return data


def _parse_json_response(method, path, content_type, body):
    c.require("application/json" in content_type.lower(), f"{method} {path} did not return JSON (Content-Type: {content_type!r})")
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"{method} {path} returned invalid JSON: {error}") from None


def verify_console_version(opener, management_endpoint, access, secret):
    version_path = "/rustfs/console/version"
    try:
        with opener.open(management_endpoint + version_path, timeout=10) as response:
            version_status = response.status
            version_ct = response.headers.get("Content-Type", "")
            version_body = response.read(1024 * 1024)
    except urllib.error.HTTPError as error:
        raise ValueError(f"GET {version_path} returned HTTP {error.code} ({error.reason})") from None
    c.require(version_status == 200, f"GET {version_path} returned unexpected HTTP {version_status}")
    version_payload = _parse_json_response("GET", version_path, version_ct, version_body)
    c.require(isinstance(version_payload, dict), f"GET {version_path} did not return a JSON object")
    for field in ("version", "version_info", "date"):
        c.require(
            isinstance(version_payload.get(field), str) and bool(version_payload[field].strip()),
            f"GET {version_path} missing non-empty {field!r} field",
        )
    version_text = version_body.decode("utf-8", errors="replace")
    c.require(access not in version_text and secret not in version_text, f"GET {version_path} leaked credentials")

    return f"GET {version_path} HTTP {version_status} application/json"


def _unique_strings(items):
    return (isinstance(items, list) and all(isinstance(item, str) and item for item in items)
            and len(set(items)) == len(items))


def _verify_console_capabilities(opener, endpoint, access, secret):
    path = "/rustfs/admin/v5/apiCapabilities"
    _, content_type, body = signed_request(opener, endpoint, "GET", path, access, secret, expected_statuses=(200,))
    offer = _parse_json_response("GET", path, content_type, body)
    c.require(isinstance(offer, dict), f"GET {path} did not return a JSON object")
    methods = offer.get("methods")
    views = offer.get("supportedViews", [])
    c.require(
        offer.get("name") == "apiCapabilities" and offer.get("apiVersion") == "v5"
        and _unique_strings(methods) and _unique_strings(offer.get("features", []))
        and isinstance(views, list)
        and all(isinstance(view, dict) and _unique_strings(view.get("views")) for view in views)
        and _unique_strings([view.get("method") for view in views]),
        f"GET {path} returned invalid capabilities",
    )
    for method in ("GetCluster", "CheckAccountPermissions"):
        c.require(method in methods, f"GET {path} did not advertise {method}")


def verify_management_api_contract(opener, management_endpoint, access, secret, bucket=CONSOLE_PERMISSIONS_DEFAULT_BUCKET):
    """Exercise the Console's signed Admin V5 discovery, identity and permission checks."""
    _verify_console_capabilities(opener, management_endpoint, access, secret)
    info_path = "/rustfs/admin/v5/cluster"
    info_status, info_ct, info_body = signed_request(
        opener, management_endpoint, "GET", info_path, access, secret, expected_statuses=(200,),
    )
    info = _parse_json_response("GET", info_path, info_ct, info_body)
    c.require(isinstance(info, dict) and bool(info), f"GET {info_path} did not return a non-empty JSON object")
    c.require(
        info.get("name") == "cluster"
        and isinstance(info.get("deploymentId"), str)
        and re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", info["deploymentId"], re.IGNORECASE)
        and isinstance(info.get("version"), str) and info.get("state") in ("ONLINE", "DEGRADED", "UNKNOWN")
        and isinstance(info.get("etag"), str) and re.fullmatch(r'"[^"]+"', info["etag"])
        and isinstance(info.get("nodes"), list)
        and all(isinstance(node, dict) and isinstance(node.get("name"), str)
                and re.fullmatch(r"nodes/[^/]+", node["name"]) for node in info["nodes"]),
        f"GET {info_path} returned invalid cluster identity",
    )

    permissions_path = "/rustfs/admin/v5/account:checkPermissions"
    expected_checks = console_permissions_checks(bucket)
    permissions_request = json.dumps(
        {"checks": expected_checks},
        separators=(",", ":"),
    ).encode("utf-8")
    perm_status, perm_ct, perm_body = signed_request(
        opener,
        management_endpoint,
        "POST",
        permissions_path,
        access,
        secret,
        body=permissions_request,
        content_type="application/json",
        expected_statuses=(200,),
    )
    perm_payload = _parse_json_response("POST", permissions_path, perm_ct, perm_body)
    results = perm_payload.get("results") if isinstance(perm_payload, dict) else None
    c.require(
        isinstance(results, list) and len(results) == len(expected_checks),
        f"POST {permissions_path} returned unexpected permission decision payload",
    )
    by_id = {
        item.get("id"): item.get("decision")
        for item in results
        if isinstance(item, dict) and isinstance(item.get("id"), str) and "potential" not in item
    }
    c.require(
        len(by_id) == len(expected_checks)
        and all(by_id.get(item["id"]) == "ALLOWED" for item in expected_checks),
        f"POST {permissions_path} returned unexpected permission decision payload",
    )
    return (
        f"GET {info_path} HTTP {info_status} application/json, "
        f"POST {permissions_path} HTTP {perm_status} application/json ({CONSOLE_PERMISSIONS_CHECK_ID}=allowed)"
    )


def verify_console_api_contract(opener, management_endpoint, access, secret, bucket=CONSOLE_PERMISSIONS_DEFAULT_BUCKET):
    version = verify_console_version(opener, management_endpoint, access, secret)
    management = verify_management_api_contract(opener, management_endpoint, access, secret, bucket)
    return f"{version}, {management}"


@contextmanager
def native_server(binary, data, api, management, access, secret, opener, stream, *, console_enabled):
    env = dict(os.environ, NO_PROXY="127.0.0.1,localhost,::1", no_proxy="127.0.0.1,localhost,::1",
               RUSTFS_CONSOLE_ENABLE=str(console_enabled).lower(), RUSTFS_ADMIN_LEGACY_ON_S3="false")
    console_args = ["--console-enable"] if console_enabled else []
    process = subprocess.Popen([
        str(binary), "server", *console_args, "--address", f"127.0.0.1:{api}", "--console-address", f"127.0.0.1:{management}",
        "--access-key", access, "--secret-key", secret, str(data),
    ], stdout=stream, stderr=subprocess.STDOUT, env=env)
    try:
        deadline = time.monotonic() + 60
        management_path = "/rustfs/console/" if console_enabled else "/health/ready"
        while time.monotonic() < deadline:
            c.require(process.poll() is None, "candidate exited before becoming ready")
            try:
                with opener.open(f"http://127.0.0.1:{api}/health/ready", timeout=2) as response:
                    c.require(response.status == 200, "S3 listener is not ready")
                with opener.open(f"http://127.0.0.1:{management}{management_path}", timeout=2) as response:
                    if console_enabled:
                        c.require(response.status == 200 and "text/html" in response.headers.get("Content-Type", ""),
                                  "Console did not return HTML")
                    else:
                        c.require(response.status == 200, "management listener is not ready")
                break
            except OSError:
                time.sleep(0.5)
        else:
            raise ValueError("candidate did not become ready within 60 seconds")
        yield
        c.require(process.poll() is None, "candidate exited during startup verification")
    finally:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=15)


def native(inputs, archive, target, output):
    started = now()
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as temp:
        binary, record = unpack(archive, target, inputs, temp)
        version = subprocess.check_output([str(binary), "--version"], text=True, timeout=60)
        c.require(version.splitlines()[0] == f"rustfs {inputs['version']}", "binary displays a different product version")
        for label, expected in (("build target", TRIPLES[target]), ("git commit", inputs["source_sha"])):
            c.require(re.search(rf"(?m)^{label}\s*:\s*{re.escape(expected)}\s*$", version), f"binary {label} mismatch")
        c.require(re.search(rf"(?m)^rust version\s*:\s*(?:rustc )?{re.escape(inputs['toolchain'])}(?:\s|$)", version), "binary toolchain mismatch")
        linkage = verify_linkage(binary, target)
        log = output / f"identity-{target}.log"
        identity_log = version if not linkage else version.rstrip("\n") + "\n\n" + linkage
        log.write_text(identity_log, encoding="utf-8")
        envelope(inputs, record, "identity", "artifact-identity", [log], started, output)
        data = Path(temp) / "data"
        data.mkdir()
        api, management = port(), port()
        while management == api:
            management = port()
        log = output / f"startup-{target}.log"
        access, secret = "release-" + os.urandom(8).hex(), os.urandom(24).hex()
        opener = no_proxy_opener()
        endpoint = f"http://127.0.0.1:{api}"
        management_endpoint = f"http://127.0.0.1:{management}"
        bucket = "/release-" + os.urandom(8).hex()
        with log.open("w", encoding="utf-8") as stream:
            with native_server(binary, data, api, management, access, secret, opener, stream, console_enabled=True):
                content = os.urandom(1024)
                s3_request(opener, endpoint, "PUT", bucket, access, secret)
                console_api = verify_console_api_contract(opener, management_endpoint, access, secret, bucket=bucket.lstrip("/"))
                s3_request(opener, endpoint, "PUT", bucket + "/roundtrip", access, secret, content)
                c.require(s3_request(opener, endpoint, "GET", bucket + "/roundtrip", access, secret) == content, "S3 round-trip bytes differ")
                s3_request(opener, endpoint, "DELETE", bucket + "/roundtrip", access, secret)
                s3_request(opener, endpoint, "DELETE", bucket, access, secret)
            with native_server(binary, data, api, management, access, secret, opener, stream, console_enabled=False):
                try:
                    with opener.open(management_endpoint + "/rustfs/console/", timeout=10) as response:
                        raise ValueError(f"disabled Console page responded with HTTP {response.status}")
                except urllib.error.HTTPError as error:
                    with error:
                        c.require(error.code == 404, f"disabled Console page returned HTTP {error.code}, expected 404")
                headless_api = verify_management_api_contract(opener, management_endpoint, access, secret)
        c.require(c.file_digest(binary) == record["binary_sha256"], "server bytes changed during native verification")
        with log.open("a", encoding="utf-8") as stream:
            stream.write(f"\nConsole: HTTP 200 text/html; Console API: {console_api}; S3: ready, bucket/object CRUD and byte-identical round trip\n")
            stream.write(f"Management API with Console disabled: {headless_api}\n")
        envelope(inputs, record, "identity", "startup", [log], started, output)


def upgrade(inputs, archive, output):
    output.mkdir(parents=True, exist_ok=True)
    plan = c.read_json(c.ROOT / ".config/release-validation-plan.json")
    c.require(c.digest(plan) == inputs["plan_sha256"], "upgrade plan changed")
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        binary, record = unpack(archive, "linux-x86_64-gnu", inputs, root)
        metadata = binary.stat()
        receipt = root / "receipt.json"
        receipt.write_text(json.dumps({"schema": 1, "workspace": str(c.ROOT.resolve()), "binary": str(binary),
                                      "size": metadata.st_size, "modified_ns": metadata.st_mtime_ns, "features": ["pyroscope"]}))
        env = dict(os.environ, CARGO_BIN_EXE_rustfs=str(binary), RUSTFS_E2E_BINARY_RECEIPT=str(receipt),
                   RUSTFS_BUILD_FEATURES="pyroscope", NO_PROXY="127.0.0.1,localhost,::1", no_proxy="127.0.0.1,localhost,::1",
                   HTTP_PROXY="", HTTPS_PROXY="", ALL_PROXY="", http_proxy="", https_proxy="", all_proxy="")
        logs = {case: [] for case in UPGRADES}
        started = now()
        sources = list(plan["upgrade_sources"]["sources"])
        previous = inputs["previous"]
        if previous["version"] not in {s["version"] for s in sources}:
            sources.append({"version": previous["version"], "artifact_name": previous["name"], "artifact_sha256": previous["sha256"]})
        for source in sources:
            directory = root / source["version"]
            directory.mkdir()
            package = directory / source["artifact_name"]
            url = f"https://github.com/{c.REPOSITORY}/releases/download/{source['version']}/{source['artifact_name']}"
            subprocess.run(["curl", "--fail", "--location", "--retry", "3", "--output", str(package), url], check=True, timeout=600)
            c.require(c.file_digest(package) == source["artifact_sha256"], "previous release digest mismatch")
            with zipfile.ZipFile(package) as previous:
                c.require(previous.namelist().count("rustfs") == 1, "ambiguous previous server")
                previous.extract("rustfs", directory)
            (directory / "rustfs").chmod(0o755)
            env["RUSTFS_UPGRADE_SOURCE_BINARY"] = str(directory / "rustfs")
            for case, test in UPGRADES.items():
                log = output / f"upgrade-{source['version']}-{case}.log"
                env["RUSTFS_E2E_LOG_DIR"] = str(root / f"logs-{source['version']}-{case}")
                with log.open("w", encoding="utf-8") as stream:
                    subprocess.run(["cargo", "test", "--locked", "-p", "e2e_test", f"upgrade_compatibility_test::{test}",
                                    "--", "--ignored", "--exact", "--nocapture"], cwd=c.ROOT, env=env,
                                   stdout=stream, stderr=subprocess.STDOUT, check=True, timeout=1800)
                c.require(re.search(r"test result: ok\. 1 passed; 0 failed;", log.read_text()), "upgrade command did not run exactly one passing test")
                c.require(c.file_digest(binary) == record["binary_sha256"], "candidate changed during upgrade tests")
                logs[case].append(log)
        for case, files in logs.items():
            envelope(inputs, record, "upgrade", case, files, started, output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("native", "upgrade"))
    parser.add_argument("--inputs", required=True)
    parser.add_argument("--archive", required=True)
    parser.add_argument("--target", choices=c.TARGETS)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    inputs = c.validate_inputs(c.read_json(args.inputs))
    if args.mode == "native":
        c.require(args.target is not None, "native verification needs a platform")
        native(inputs, args.archive, args.target, args.output)
    else:
        upgrade(inputs, args.archive, args.output)


if __name__ == "__main__":
    main()
