#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Wait for the same data, management and UI endpoints used by Console Playwright."""

from contextlib import closing
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import json
import os
import re
import time
from urllib.parse import urlsplit


def endpoint(name, value):
    try:
        url = urlsplit(value)
        port = url.port
    except ValueError:
        raise SystemExit(f"Invalid {name}") from None
    if (
        url.scheme not in ("http", "https")
        or not url.hostname
        or port == 0
        or url.username is not None
        or any(c.isspace() or c in "\\?#" for c in value)
        or (name != "CONSOLE_URL" and url.path not in ("", "/"))
    ):
        raise SystemExit(f"Invalid {name}. Only CONSOLE_URL may include a path.")
    return url


def targets(env):
    if not env.get("S3_URL"):
        raise SystemExit("Set s3_url explicitly when supplying an external console_url.")
    s3 = endpoint("S3_URL", env["S3_URL"])
    ui = endpoint("CONSOLE_URL", env["CONSOLE_URL"])
    admin = endpoint("ADMIN_URL", env["ADMIN_URL"]) if env.get("ADMIN_URL") else ui
    base = env.get("CONSOLE_BASE_PATH") or ui.path.rstrip("/") or "/rustfs/console"
    if not base.startswith("/") or base.startswith("//") or any(c.isspace() or c in "\\?#" for c in base):
        raise SystemExit("console_base_path must be an absolute path.")
    return [
        ("S3", s3, "/health/ready"),
        ("management", admin, "/health/ready"),
        ("Console", ui, base.rstrip("/") + "/"),
    ]


def readiness_error(name, url, path):
    # Direct connections bypass ambient proxies and never follow a redirect to another service.
    client = HTTPSConnection if url.scheme == "https" else HTTPConnection
    with closing(client(url.hostname, url.port, timeout=3)) as conn:
        conn.request("GET", path, headers={"Cache-Control": "no-cache"})
        response = conn.getresponse()
        if response.status != 200:
            return f"HTTP {response.status}, expected 200"
        if response.getheader("Location"):
            return "unexpected redirect"
        media = response.headers.get_content_type()
        body = response.read(1024 * 1024)
        if name == "Console":
            script = re.search(rb"""<script\b[^>]*\bsrc=["'][^"']*/_next/static/[^"']+\.js""", body)
            if media != "text/html" or b"RustFS" not in body or not script:
                return "expected the RustFS Console entry page at the configured base path"
            return None
        if media != "application/json":
            return "expected JSON from /health/ready"
        if response.getheader("Age") is not None:
            return "received a cached /health/ready response"
        payload = json.loads(body)
        if not isinstance(payload, dict) or payload.get("ready") is not True:
            return "expected ready=true from /health/ready"
        if name == "S3":
            return None if payload.get("status") == "ok" else "expected status=ok from the data listener"
        if "status" in payload:
            return "received data-plane health, check ADMIN_URL and use an image with separate management"
        directives = {part.strip().lower() for part in response.getheader("Cache-Control", "").split(",")}
        return None if "no-store" in directives else "missing Cache-Control: no-store on management health"


def wait(env, timeout=90):
    checks = targets(env)
    deadline = time.monotonic() + timeout
    while True:
        for name, url, path in checks:
            try:
                error = readiness_error(name, url, path)
            except (HTTPException, OSError, ValueError) as exc:
                error = type(exc).__name__
            if error:
                break
        else:
            print("S3, management and Console are ready")
            return
        if time.monotonic() >= deadline:
            raise SystemExit(f"{name} did not become ready within {timeout}s ({error})")
        time.sleep(2)


if __name__ == "__main__":
    wait(os.environ)
