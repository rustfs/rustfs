#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Unit and loopback contract tests for scripts/release/verify.py."""
from __future__ import annotations

import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

import candidate as c
import verify
from test_candidate import archive, inputs

ROOT = c.ROOT
CAPABILITIES = {"name": "apiCapabilities", "apiVersion": "v5", "methods": ["GetCluster", "CheckAccountPermissions"]}
CLUSTER = {
    "name": "cluster", "deploymentId": "01234567-89ab-4def-8123-456789abcdef",
    "version": "1.2.3", "state": "ONLINE", "nodes": [{"name": "nodes/one"}], "etag": '"current"',
}


def _verify_sigv4(method, path, headers, body, access, secret):
    auth = headers.get("Authorization", "")
    prefix = "AWS4-HMAC-SHA256 "
    if not auth.startswith(prefix):
        return False, "missing SigV4 authorization header"
    parts = dict(item.split("=", 1) for item in auth[len(prefix):].split(", "))
    credential = parts.get("Credential", "")
    signed_headers = parts.get("SignedHeaders", "")
    signature = parts.get("Signature", "")
    cred_parts = credential.split("/")
    if len(cred_parts) != 5 or cred_parts[0] != access or cred_parts[2:] != ["us-east-1", "s3", "aws4_request"]:
        return False, f"unexpected SigV4 credential: {credential}"
    date = cred_parts[1]
    timestamp = headers.get("X-Amz-Date", "")
    payload_hash = hashlib.sha256(body).hexdigest()
    if headers.get("X-Amz-Content-Sha256") != payload_hash:
        return False, "payload digest mismatch"
    lowered = {k.lower(): v.strip() for k, v in headers.items()}
    names = signed_headers.split(";")
    canonical_headers = "".join(f"{name}:{lowered[name]}\n" for name in names)
    canonical = f"{method}\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    scope = f"{date}/us-east-1/s3/aws4_request"
    to_sign = f"AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    key = ("AWS4" + secret).encode()
    for part in (date, "us-east-1", "s3", "aws4_request"):
        key = hmac.digest(key, part.encode(), "sha256")
    expected = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(signature, expected):
        return False, "signature mismatch"
    return True, "ok"


def _fixture_server(target, value, *, permissions_status=200, headless_permissions_status=200):
    version = (
        f"rustfs {value['version']}\n"
        f"build target : {verify.TRIPLES[target]}\n"
        f"git commit   : {value['source_sha']}\n"
        f"rust version : {value['toolchain']}\n"
    )
    return f'''#!/usr/bin/env python3
import json, os, sys, threading
from http.server import BaseHTTPRequestHandler, HTTPServer
store = {{}}
console_enabled = os.environ.get('RUSTFS_CONSOLE_ENABLE') == 'true'
if '--version' in sys.argv:
    print({version!r}, end='')
else:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass
        def do_GET(self):
            if self.path.startswith('/rustfs/console/') and not console_enabled:
                self.send_response(404); self.end_headers(); return
            if self.path == '/rustfs/console/version':
                payload = json.dumps({{'version': {value['version']!r}, 'version_info': 'RELEASE.fixture', 'date': '2026-01-01T00:00:00Z'}}).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(payload)
                return
            if self.path in ('/rustfs/admin/v5/apiCapabilities', '/rustfs/admin/v5/cluster'):
                if not self.headers.get('Authorization', '').startswith('AWS4-HMAC-SHA256 '):
                    self.send_response(403); self.end_headers(); return
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write({json.dumps(CAPABILITIES).encode()!r} if self.path.endswith('/apiCapabilities') else {json.dumps(CLUSTER).encode()!r})
                return
            self.send_response(200)
            self.send_header('Content-Type', 'text/html')
            self.end_headers()
            self.wfile.write(store.get(self.path, b'<html>fixture</html>'))
        def do_POST(self):
            length = int(self.headers.get('Content-Length', '0'))
            body = json.loads(self.rfile.read(length).decode())
            if self.path == '/rustfs/admin/v5/account:checkPermissions' and self.headers.get('Authorization', '').startswith('AWS4-HMAC-SHA256 '):
                status = {permissions_status} if console_enabled else {headless_permissions_status}
                if status != 200:
                    self.send_response(status)
                    self.end_headers()
                    return
                results = [{{'id': item['id'], 'decision': 'ALLOWED'}} for item in body.get('checks', [])]
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(json.dumps({{'results': results}}).encode())
                return
            self.send_response(404); self.end_headers()
        def do_PUT(self):
            store[self.path] = self.rfile.read(int(self.headers.get('Content-Length', '0')))
            self.send_response(200); self.end_headers()
        def do_DELETE(self):
            store.pop(self.path, None)
            self.send_response(204); self.end_headers()
    api = sys.argv[sys.argv.index('--address')+1].split(':')
    server = HTTPServer((api[0], int(api[1])), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    address = sys.argv[sys.argv.index('--console-address')+1]
    host, port = address.split(':')
    HTTPServer((host, int(port)), Handler).serve_forever()
'''


class MacOSLinkageTests(unittest.TestCase):
    def test_accepts_apple_system_dylibs_and_frameworks(self):
        output = (
            "/tmp/rustfs:\n"
            "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)\n"
            "\t/usr/lib/libobjc.A.dylib (compatibility version 1.0.0, current version 228.0.0)\n"
            "\t/usr/lib/libiconv.2.dylib (compatibility version 7.0.0, current version 7.0.0)\n"
            "\t/System/Library/Frameworks/CoreFoundation.framework/Versions/A/CoreFoundation (compatibility version 150.0.0, current version 3038.1.255)\n"
            "\t/System/Library/Frameworks/Security.framework/Versions/A/Security (compatibility version 1.0.0, current version 61439.1.1, weak)\n"
        )
        deps = verify.check_macos_linkage_output(output, binary=Path("/tmp/rustfs"))
        self.assertEqual(len(deps), 5)
        self.assertIn("/usr/lib/libSystem.B.dylib", deps)
        self.assertIn("/System/Library/Frameworks/Security.framework/Versions/A/Security", deps)

    def test_accepts_universal_binary_and_ignores_self_reference(self):
        with tempfile.TemporaryDirectory() as temp:
            binary = Path(temp) / "rustfs"
            binary.write_bytes(b"")
            resolved = str(binary.resolve())
            output = (
                f"{resolved} (architecture arm64):\n"
                f"\t{resolved} (compatibility version 0.0.0, current version 0.0.0)\n"
                "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)\n"
                f"{resolved} (architecture x86_64):\n"
                "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)\n"
            )
            deps = verify.check_macos_linkage_output(output, binary=binary)
            self.assertEqual(deps, ["/usr/lib/libSystem.B.dylib", "/usr/lib/libSystem.B.dylib"])

    def test_rejects_homebrew_liblzma_and_other_non_system_dylibs(self):
        disallowed_entries = [
            "/opt/homebrew/opt/xz/lib/liblzma.5.dylib",
            "/usr/local/lib/liblzma.5.dylib",
            "@rpath/libcustom.dylib",
            "@loader_path/libfoo.dylib",
            "@executable_path/../Frameworks/Foo.framework/Foo",
            "/usr/lib/../../opt/homebrew/opt/xz/lib/liblzma.5.dylib",
            "/usr/lib/./liblzma.5.dylib",
            "/usr/lib/",
            "/usr/libfake/libSystem.B.dylib",
            "/System/LibraryFake/Frameworks/Foo.framework/Foo",
        ]
        for bad in disallowed_entries:
            with self.subTest(dylib=bad):
                output = (
                    "/tmp/rustfs:\n"
                    "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)\n"
                    f"\t{bad} (compatibility version 5.0.0, current version 5.6.0)\n"
                )
                with self.assertRaisesRegex(ValueError, "disallowed non-system shared libraries"):
                    verify.check_macos_linkage_output(output, binary=Path("/tmp/rustfs"))

    def test_rejects_non_object_file_empty_or_malformed_otool_output(self):
        for output in (
            "",
            "/tmp/rustfs: is not an object file\n",
            "/tmp/rustfs:\n",
            "\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)\n",
        ):
            with self.subTest(output=output), self.assertRaises(ValueError):
                verify.check_macos_linkage_output(output, binary=Path("/tmp/rustfs"))

    def test_verify_linkage_requires_otool_and_handles_tool_failure(self):
        with patch.object(verify.shutil, "which", return_value=None):
            with self.assertRaisesRegex(ValueError, "otool is required"):
                verify.verify_linkage(Path("/tmp/rustfs"), "macos-aarch64")
        with patch.object(verify.shutil, "which", return_value="/usr/bin/otool"), \
                patch.object(verify.subprocess, "run", return_value=subprocess.CompletedProcess([], 1, "", "corrupt Mach-O")):
            with self.assertRaisesRegex(ValueError, "otool -L failed"):
                verify.verify_linkage(Path("/tmp/rustfs"), "macos-aarch64")


class MuslStaticLinkageTests(unittest.TestCase):
    def test_accepts_static_and_static_pie_readelf_output(self):
        pure_static = "\nThere is no dynamic section in this file.\n"
        self.assertEqual(verify.check_musl_readelf_output(pure_static), [])
        static_pie = (
            "\nDynamic section at offset 0x2d00 contains 6 entries:\n"
            "  Tag        Type                         Name/Value\n"
            " 0x0000000000000019 (INIT_ARRAY)         0x560\n"
            " 0x000000000000001b (INIT_ARRAYSZ)       16 (bytes)\n"
            " 0x000000006ffffffb (FLAGS_1)            Flags: PIE\n"
            " 0x0000000000000000 (NULL)               0x0\n"
        )
        self.assertEqual(verify.check_musl_readelf_output(static_pie), [])
        llvm_static_pie = (
            "DynamicSection [ (2 entries)\n"
            "  Tag                Type                 Name/Value\n"
            "  0x000000006FFFFFFB FLAGS_1              PIE\n"
            "  0x0000000000000000 NULL                 0x0\n"
            "]\n"
        )
        self.assertEqual(verify.check_musl_readelf_output(llvm_static_pie), [])

    def test_rejects_dynamic_needed_dependencies_in_readelf(self):
        for output, expected in (
            (
                "Dynamic section at offset 0x2de0 contains 27 entries:\n"
                "  Tag        Type                         Name/Value\n"
                " 0x0000000000000001 (NEEDED)             Shared library: [libc.so.6]\n"
                " 0x0000000000000001 (NEEDED)             Shared library: [libgcc_s.so.1]\n",
                "libc.so.6, libgcc_s.so.1",
            ),
            (
                "Dynamic section at offset 0x1000 contains 4 entries:\n"
                " 0x0000000000000001 NEEDED               Shared library: [libc.musl-x86_64.so.1]\n",
                "libc.musl-x86_64.so.1",
            ),
        ):
            with self.subTest(expected=expected):
                with self.assertRaisesRegex(ValueError, "NEEDED") as ctx:
                    verify.check_musl_readelf_output(output)
                self.assertIn(expected, str(ctx.exception))

    def test_rejects_empty_or_unexpected_readelf_output(self):
        for output in ("", "readelf: Error: Not an ELF file\n", "unexpected text\n"):
            with self.subTest(output=output), self.assertRaises(ValueError):
                verify.check_musl_readelf_output(output)

    def test_ldd_fallback_accepts_static_and_rejects_dynamic_or_non_elf(self):
        self.assertEqual(verify.check_musl_ldd_output("\tstatically linked\n"), [])
        self.assertEqual(verify.check_musl_ldd_output("\tnot a dynamic executable\n"), [])
        for bad in (
            "",
            "\tlinux-vdso.so.1 (0x00007ffd00000000)\n\tlibc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x00007f0000000000)\n",
            "\tliblzma.so.5 => not found\n",
            "ldd: /tmp/rustfs: No such file or directory\n",
        ):
            with self.subTest(output=bad), self.assertRaises(ValueError):
                verify.check_musl_ldd_output(bad)

        with tempfile.TemporaryDirectory() as temp:
            elf = Path(temp) / "rustfs"
            elf.write_bytes(b"\x7fELF" + b"\x00" * 60)
            with patch.object(verify.shutil, "which", side_effect=lambda name: "/usr/bin/ldd" if name == "ldd" else None), \
                    patch.object(verify.subprocess, "run", return_value=subprocess.CompletedProcess([], 1, "", "\tnot a dynamic executable\n")):
                log = verify.verify_linkage(elf, "linux-x86_64-musl")
                self.assertIn("== linkage (ldd) ==", log)
                self.assertIn("not a dynamic executable", log)

            script = Path(temp) / "not-elf"
            script.write_text("#!/bin/sh\n", encoding="utf-8")
            with patch.object(verify.shutil, "which", side_effect=lambda name: "/usr/bin/ldd" if name == "ldd" else None):
                with self.assertRaisesRegex(ValueError, "not an ELF binary"):
                    verify.verify_linkage(script, "linux-aarch64-musl")

    def test_fails_when_neither_readelf_nor_ldd_is_available(self):
        with patch.object(verify.shutil, "which", return_value=None):
            with self.assertRaisesRegex(ValueError, "neither readelf nor ldd"):
                verify.verify_linkage(Path("/tmp/rustfs"), "linux-x86_64-musl")

    def test_non_applicable_targets_return_empty_linkage_log(self):
        with patch.object(verify.shutil, "which", return_value=None):
            self.assertEqual(verify.verify_linkage(Path("/tmp/rustfs"), "linux-x86_64-gnu"), "")
            self.assertEqual(verify.verify_linkage(Path("/tmp/rustfs.exe"), "windows-x86_64"), "")


class ConsoleApiContractTests(unittest.TestCase):
    def _serve(self, routes):
        access = "release-access-key"
        secret = "release-secret-key-material-0123456789abcdef"
        seen = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def _handle(self, method):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                seen.append((method, self.path, dict(self.headers.items()), body))
                handler = routes.get((method, self.path))
                if handler is None:
                    self.send_response(404)
                    self.end_headers()
                    return
                status, content_type, payload, extra_headers = handler(self.headers, body, access, secret)
                self.send_response(status)
                if content_type is not None:
                    self.send_header("Content-Type", content_type)
                for key, val in extra_headers.items():
                    self.send_header(key, val)
                self.end_headers()
                if payload:
                    self.wfile.write(payload)

            def do_GET(self):
                self._handle("GET")

            def do_POST(self):
                self._handle("POST")

        server = HTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        host, port = server.server_address
        return f"http://{host}:{port}", access, secret, seen

    def _valid_routes(self):
        def version_handler(headers, body, access, secret):
            payload = json.dumps({
                "version": "1.2.3",
                "version_info": "RELEASE.2026-01-01T00:00:00Z@1.2.3",
                "date": "2026-01-01T00:00:00Z",
            }).encode()
            return 200, "application/json", payload, {}

        def signed_get(path, value):
            def handler(headers, body, access, secret):
                ok, reason = _verify_sigv4("GET", path, headers, body, access, secret)
                if not ok:
                    return 403, "application/xml", reason.encode(), {}
                return 200, "application/json", json.dumps(value).encode(), {}
            return handler

        def permissions_handler(headers, body, access, secret):
            ok, reason = _verify_sigv4("POST", "/rustfs/admin/v5/account:checkPermissions", headers, body, access, secret)
            if not ok:
                return 403, "application/xml", reason.encode(), {}
            request = json.loads(body.decode())
            results = [{"id": item["id"], "decision": "ALLOWED"} for item in reversed(request["checks"])]
            return 200, "application/json", json.dumps({"results": results}).encode(), {}

        return {
            ("GET", "/rustfs/console/version"): version_handler,
            ("GET", "/rustfs/admin/v5/apiCapabilities"): signed_get("/rustfs/admin/v5/apiCapabilities", CAPABILITIES),
            ("GET", "/rustfs/admin/v5/cluster"): signed_get("/rustfs/admin/v5/cluster", CLUSTER),
            ("POST", "/rustfs/admin/v5/account:checkPermissions"): permissions_handler,
        }

    def test_valid_console_and_admin_v5_contract_passes_with_verified_sigv4(self):
        endpoint, access, secret, seen = self._serve(self._valid_routes())
        summary = verify.verify_console_api_contract(verify.no_proxy_opener(), endpoint, access, secret)
        self.assertIn("GET /rustfs/console/version HTTP 200 application/json", summary)
        self.assertIn("GET /rustfs/admin/v5/cluster HTTP 200 application/json", summary)
        self.assertIn("POST /rustfs/admin/v5/account:checkPermissions HTTP 200 application/json (console-smoke=allowed)", summary)
        self.assertEqual([(method, path) for method, path, _, _ in seen], [
            ("GET", "/rustfs/console/version"),
            ("GET", "/rustfs/admin/v5/apiCapabilities"),
            ("GET", "/rustfs/admin/v5/cluster"),
            ("POST", "/rustfs/admin/v5/account:checkPermissions"),
        ])
        post_headers, post_body = seen[3][2], seen[3][3]
        self.assertEqual(post_headers.get("Content-Type"), "application/json")
        bucket = {"bucket": "console-contract-probe", "authType": "REST-HEADER"}
        self.assertEqual(json.loads(post_body.decode()), {"checks": [
            {"id": "console-smoke", "action": "s3:ListAllMyBuckets"},
            {"id": "bucket-policy-put", "action": "s3:PutBucketPolicy", **bucket},
            {"id": "bucket-policy-delete", "action": "s3:DeleteBucketPolicy", **bucket},
            {"id": "bucket-encryption", "action": "s3:PutBucketEncryption", **bucket},
            {"id": "bucket-cors-aws", "action": "s3:PutBucketCORS", **bucket},
            {"id": "bucket-cors", "action": "s3:PutBucketCors", **bucket},
            {"id": "bucket-tagging", "action": "s3:PutBucketTagging", **bucket},
            {"id": "bucket-versioning", "action": "s3:PutBucketVersioning", **bucket},
            {"id": "bucket-quota", "action": "admin:SetBucketQuota"},
            {"id": "bucket-object-lock", "action": "s3:PutBucketObjectLockConfiguration", **bucket},
        ]})

    def test_rejects_missing_or_invalid_v5_discovery_before_other_requests(self):
        for change in ({"methods": ["GetCluster"]}, {"methods": ["CheckAccountPermissions"]},
                       {"apiVersion": "v4"}, {"methods": CAPABILITIES["methods"] * 2},
                       {"supportedViews": [{"method": "GetCluster", "views": [None]}]}):
            with self.subTest(change=change):
                routes = self._valid_routes()
                payload = json.dumps({**CAPABILITIES, **change}).encode()
                routes[("GET", "/rustfs/admin/v5/apiCapabilities")] = lambda *args: (200, "application/json", payload, {})
                endpoint, access, secret, seen = self._serve(routes)
                with self.assertRaisesRegex(ValueError, "apiCapabilities"):
                    verify.verify_management_api_contract(verify.no_proxy_opener(), endpoint, access, secret)
                self.assertEqual([path for _, path, _, _ in seen], ["/rustfs/admin/v5/apiCapabilities"])

    def test_rejects_legacy_or_invalid_cluster_identity(self):
        for value in ({"mode": "local"}, {**CLUSTER, "deploymentId": "unknown"}, {**CLUSTER, "etag": "unquoted"},
                      {**CLUSTER, "nodes": [{"name": "not-a-node"}]}, {**CLUSTER, "state": "online"}):
            with self.subTest(cluster=value):
                routes = self._valid_routes()
                routes[("GET", "/rustfs/admin/v5/cluster")] = lambda *args: (200, "application/json", json.dumps(value).encode(), {})
                endpoint, access, secret, seen = self._serve(routes)
                with self.assertRaisesRegex(ValueError, "cluster"):
                    verify.verify_management_api_contract(verify.no_proxy_opener(), endpoint, access, secret)
                self.assertNotIn("POST", [method for method, _, _, _ in seen])

    def test_every_named_v5_permission_must_be_allowed_without_potential(self):
        for result in ({"decision": "allowed"}, {"decision": "DENIED"}, {"decision": "UNKNOWN"},
                       {"potential": True}, {"id": "bucket-quota"}, {"id": "unrequested"}):
            with self.subTest(result=result):
                decisions = [{"id": check["id"], "decision": "ALLOWED"} for check in verify.console_permissions_checks()]
                decisions[-1].update(result)
                routes = self._valid_routes()
                payload = json.dumps({"results": decisions}).encode()
                routes[("POST", "/rustfs/admin/v5/account:checkPermissions")] = lambda *args: (200, "application/json", payload, {})
                endpoint, access, secret, _ = self._serve(routes)
                with self.assertRaisesRegex(ValueError, "unexpected permission decision"):
                    verify.verify_management_api_contract(verify.no_proxy_opener(), endpoint, access, secret)

    def test_rejects_426_upgrade_required_and_route_skew_on_account_permissions(self):
        for status in (400, 426, 404, 405, 403, 500, 501):
            with self.subTest(status=status):
                routes = self._valid_routes()
                routes[("POST", "/rustfs/admin/v5/account:checkPermissions")] = lambda h, b, a, s, code=status: (code, "text/plain", b"", {})
                endpoint, access, secret, _ = self._serve(routes)
                with self.assertRaisesRegex(ValueError, rf"POST /rustfs/admin/v5/account:checkPermissions returned HTTP {status}"):
                    verify.verify_console_api_contract(verify.no_proxy_opener(), endpoint, access, secret)

    def test_rejects_malformed_or_denied_account_permissions_payload(self):
        bad_responses = [
            (200, "text/html", b"<html>console</html>", {}),
            (200, "application/json", b"not-json", {}),
            (200, "application/json", b'{"results":[]}', {}),
            (200, "application/json", b'{"results":[{"id":"console-smoke","decision":"denied"}]}', {}),
            (200, "application/json", b'{"results":[{"id":"wrong","decision":"allowed"}]}', {}),
            (302, "text/html", b"", {"Location": "/rustfs/console/"}),
        ]
        for response in bad_responses:
            with self.subTest(response=response):
                routes = self._valid_routes()
                routes[("POST", "/rustfs/admin/v5/account:checkPermissions")] = lambda h, b, a, s, r=response: r
                endpoint, access, secret, _ = self._serve(routes)
                with self.assertRaises(ValueError):
                    verify.verify_console_api_contract(verify.no_proxy_opener(), endpoint, access, secret)

    def test_rejects_broken_admin_v5_cluster_and_console_version(self):
        for status in (404, 405, 426, 500):
            with self.subTest(route="v5/cluster", status=status):
                routes = self._valid_routes()
                routes[("GET", "/rustfs/admin/v5/cluster")] = lambda h, b, a, s, code=status: (code, "application/json", b"{}", {})
                endpoint, access, secret, _ = self._serve(routes)
                with self.assertRaisesRegex(ValueError, rf"GET /rustfs/admin/v5/cluster returned HTTP {status}"):
                    verify.verify_console_api_contract(verify.no_proxy_opener(), endpoint, access, secret)

        routes = self._valid_routes()
        routes[("GET", "/rustfs/admin/v5/cluster")] = lambda h, b, a, s: (200, "application/json", b"{}", {})
        endpoint, access, secret, _ = self._serve(routes)
        with self.assertRaisesRegex(ValueError, "non-empty JSON object"):
            verify.verify_console_api_contract(verify.no_proxy_opener(), endpoint, access, secret)

        routes = self._valid_routes()
        routes[("GET", "/rustfs/console/version")] = lambda h, b, a, s: (
            200, "application/json", json.dumps({"version": "1.2.3", "version_info": s, "date": "2026-01-01"}).encode(), {}
        )
        endpoint, access, secret, _ = self._serve(routes)
        with self.assertRaisesRegex(ValueError, "leaked credentials"):
            verify.verify_console_api_contract(verify.no_proxy_opener(), endpoint, access, secret)

        routes = self._valid_routes()
        routes[("GET", "/rustfs/console/version")] = lambda h, b, a, s: (404, "text/plain", b"not found", {})
        endpoint, access, secret, _ = self._serve(routes)
        with self.assertRaisesRegex(ValueError, "GET /rustfs/console/version returned HTTP 404"):
            verify.verify_console_api_contract(verify.no_proxy_opener(), endpoint, access, secret)


class NativeCliHardeningTests(unittest.TestCase):
    def _run_native(self, target, source, tools_scripts, output_name="receipts"):
        value = inputs()
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            tools = path / "tools"
            tools.mkdir()
            for name, content in tools_scripts.items():
                tool = tools / name
                tool.write_text(content, encoding="utf-8")
                tool.chmod(0o755)
            c.write_json(path / "inputs.json", value)
            binary = archive(path, target, value, binary=source.encode())
            output = path / output_name
            env = dict(
                os.environ,
                PATH=str(tools) + os.pathsep + os.environ.get("PATH", ""),
                GITHUB_WORKFLOW_REF=f"{c.REPOSITORY}/.github/workflows/release-complete.yml@refs/heads/main",
                GITHUB_RUN_ID="80",
                GITHUB_RUN_ATTEMPT="1",
                GITHUB_SHA="c" * 40,
            )
            args = [
                sys.executable, str(ROOT / "scripts/release/verify.py"), "native",
                "--inputs", str(path / "inputs.json"),
                "--archive", str(binary),
                "--target", target,
                "--output", str(output),
            ]
            result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=30)
            receipts = sorted(p.name for p in output.glob("*.json")) if output.exists() else []
            identity_log = (output / f"identity-{target}.log").read_text() if (output / f"identity-{target}.log").is_file() else ""
            startup_log = (output / f"startup-{target}.log").read_text() if (output / f"startup-{target}.log").is_file() else ""
            return result, receipts, identity_log, startup_log

    def test_macos_cli_rejects_homebrew_liblzma_before_emitting_receipts(self):
        value = inputs()
        source = _fixture_server("macos-aarch64", value)
        bad_otool = (
            "#!/bin/sh\n"
            "printf '%s:\\n' \"$2\"\n"
            "printf '\\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)\\n'\n"
            "printf '\\t/opt/homebrew/opt/xz/lib/liblzma.5.dylib (compatibility version 8.0.0, current version 8.6.0)\\n'\n"
        )
        result, receipts, _, _ = self._run_native("macos-aarch64", source, {"otool": bad_otool})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("/opt/homebrew/opt/xz/lib/liblzma.5.dylib", result.stderr)
        self.assertEqual(receipts, [])

    def test_musl_cli_accepts_static_and_rejects_dynamic_needed_library(self):
        value = inputs()
        source = _fixture_server("linux-x86_64-musl", value)
        static_readelf = "#!/bin/sh\nprintf '\\nThere is no dynamic section in this file.\\n'\n"
        ok_result, ok_receipts, identity_log, startup_log = self._run_native(
            "linux-x86_64-musl", source, {"readelf": static_readelf},
        )
        self.assertEqual(ok_result.returncode, 0, ok_result.stderr)
        self.assertEqual(
            ok_receipts,
            ["identity-linux-x86_64-musl-artifact-identity.json", "identity-linux-x86_64-musl-startup.json"],
        )
        self.assertIn("== linkage (readelf -d --wide) ==", identity_log)
        self.assertIn("There is no dynamic section in this file.", identity_log)
        self.assertIn("POST /rustfs/admin/v5/account:checkPermissions HTTP 200", startup_log)
        self.assertIn("Management API with Console disabled: GET /rustfs/admin/v5/cluster HTTP 200", startup_log)

        dynamic_readelf = (
            "#!/bin/sh\n"
            "printf 'Dynamic section at offset 0x2de0 contains 2 entries:\\n'\n"
            "printf ' 0x0000000000000001 (NEEDED)             Shared library: [libc.so.6]\\n'\n"
        )
        bad_result, bad_receipts, _, _ = self._run_native(
            "linux-x86_64-musl", source, {"readelf": dynamic_readelf},
        )
        self.assertNotEqual(bad_result.returncode, 0)
        self.assertIn("libc.so.6", bad_result.stderr)
        self.assertEqual(bad_receipts, [])

    def test_cli_rejects_console_426_even_when_static_html_returns_200(self):
        value = inputs()
        source = _fixture_server("macos-aarch64", value, permissions_status=426)
        clean_otool = (
            "#!/bin/sh\n"
            "printf '%s:\\n' \"$2\"\n"
            "printf '\\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0, current version 1351.0.0)\\n'\n"
        )
        result, receipts, _, _ = self._run_native("macos-aarch64", source, {"otool": clean_otool})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("POST /rustfs/admin/v5/account:checkPermissions returned HTTP 426", result.stderr)
        self.assertNotIn("identity-macos-aarch64-startup.json", receipts)


    def test_cli_rejects_missing_permissions_when_console_is_disabled(self):
        value = inputs()
        source = _fixture_server("linux-x86_64-musl", value, headless_permissions_status=404)
        static_readelf = "#!/bin/sh\nprintf 'There is no dynamic section in this file.\\n'\n"
        result, receipts, _, _ = self._run_native("linux-x86_64-musl", source, {"readelf": static_readelf})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("POST /rustfs/admin/v5/account:checkPermissions returned HTTP 404", result.stderr)
        self.assertNotIn("identity-linux-x86_64-musl-startup.json", receipts)


if __name__ == "__main__":
    unittest.main()
