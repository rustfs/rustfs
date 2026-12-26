#!/usr/bin/env python3
"""Run the rendered RustFS Compose probes locally. Requires Compose, sh, curl and jq."""

import json
import os
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MAIN = "docker-compose.yml"
SIMPLE = "docker-compose-simple.yml"
DECOMMISSION = "docker-compose.decommission.yml"
OBSERVABILITY = ".docker/observability/docker-compose-example-for-rustfs.yml"
SITES = ".docker/test/site-replication/docker-compose.yml"
CLUSTER = ".docker/compose/docker-compose.cluster.yaml"
EXAMPLES = {
    MAIN: ["rustfs", "rustfs-dev"],
    SIMPLE: ["rustfs"],
    DECOMMISSION: ["rustfs-decommission-latest"],
    OBSERVABILITY: ["rustfs"],
    SITES: ["rustfs-site1", "rustfs-site2", "rustfs-site3"],
}
READY = b'{"status":"ok","ready":true}'


def services(path):
    result = subprocess.check_output(
        ["docker", "compose", "--profile", "*", "-f", path, "config", "--format", "json"],
        cwd=ROOT,
        env=dict(os.environ, RUSTFS_SITE_REPL_IMAGE="rustfs/rustfs:test", RUSTFS_SITE_REPL_RC_IMAGE="rustfs/rc:test"),
    )
    return json.loads(result)["services"]


class Endpoint(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requests.append(self.path)
        code, body, headers = self.server.response
        self.send_response_only(code)
        self.send_header("Date", headers.get("Date", self.date_time_string()))
        self.send_header("Content-Type", headers.get("Content-Type", "application/json"))
        if "Age" in headers:
            self.send_header("Age", headers["Age"])
        self.end_headers()
        self.wfile.write(body)


class ComposeReadiness(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.examples = {path: services(path) for path in [*EXAMPLES, CLUSTER]}

    def test_startup_dependencies(self):
        self.assertEqual(self.examples[MAIN]["nginx"]["depends_on"]["rustfs"]["condition"], "service_healthy")
        for path, helper in [(SIMPLE, "volume-permission-helper"), (OBSERVABILITY, "rustfs-init")]:
            self.assertEqual(
                self.examples[path]["rustfs"]["depends_on"][helper]["condition"], "service_completed_successfully"
            )
        for name in EXAMPLES[SITES]:
            self.assertEqual(
                self.examples[SITES]["site-replication-setup"]["depends_on"][name]["condition"], "service_healthy"
            )
        for path, names in [(SITES, EXAMPLES[SITES]), (CLUSTER, [f"node{i}" for i in range(4)])]:
            for name in names:
                self.assertFalse(set(self.examples[path][name].get("depends_on", {})).intersection(names), name)

    def test_tls_mount(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            certs = root / "tls"
            certs.mkdir()
            entry = root / "entrypoint"
            entry.write_text('#!/bin/sh\necho "$RUSTFS_TLS_PATH" "$@"\n')
            entry.chmod(0o700)
            command = self.examples[MAIN]["rustfs"]["entrypoint"]
            args = [
                s.replace("$$", "$").replace("/opt/tls", str(certs)).replace("/etc/rustfs/entrypoint.sh", str(entry))
                for s in command
            ]

            def invoke(**env):
                return subprocess.check_output(
                    [*args, "--version"], env={"PATH": os.environ["PATH"], **env}, text=True
                ).strip()

            self.assertEqual(invoke(), "--version")
            self.assertEqual(invoke(RUSTFS_TLS_PATH="/custom"), "/custom --version")
            # Even an incomplete mount must reach the server's TLS validation.
            (certs / "rustfs_cert.pem").touch()
            self.assertEqual(invoke(), f"{certs} --version")
            self.assertEqual(invoke(RUSTFS_TLS_PATH="/custom"), "/custom --version")

    def test_data_readiness(self):
        cases = [
            (200, READY, {}),
            (302, READY, {}),
            (204, READY, {}),
            (503, READY, {}),
            (200, b"<html>Log in</html>", {"Content-Type": "text/html"}),
            (200, READY, {"Content-Type": "text/html"}),
            (200, b'{"status":"ok"}', {}),
            (200, b'{"status":"ok","ready":false}', {}),
            (200, b'{"status":"degraded","ready":true}', {}),
            (200, READY + b"\n" + READY, {}),
            (200, READY, {"Age": "42"}),
            (200, READY, {"Date": "Sun, 06 Nov 1994 08:49:37 GMT"}),
        ]
        with tempfile.TemporaryDirectory() as mount, HTTPServer(("127.0.0.1", 0), Endpoint) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                for path, names in EXAMPLES.items():
                    for name in names:
                        check = self.examples[path][name]["healthcheck"]
                        command = check["test"]
                        self.assertEqual(command[:3], ["CMD", "sh", "-ec"])
                        self.assertIn(check["start_period"], {"20s", "40s", "300s", "5m0s", "5m"})
                        self.assertGreater(int(check["timeout"].removesuffix("s")), 5)
                        self.assertIn("--max-time 5", command[3])
                        self.assertNotIn("9001", command[3])
                        # Compose escapes literal dollar signs when re-serializing configuration.
                        script = (
                            command[3]
                            .replace("$$", "$")
                            .replace("9000", str(server.server_port))
                            .replace("/opt/tls", mount)
                        )
                        for index, response in enumerate(cases):
                            with self.subTest(path=path, service=name, response=response):
                                server.response = response
                                server.requests = []
                                run = subprocess.run(
                                    ["sh", "-ec", script],
                                    env={"PATH": os.environ["PATH"], "http_proxy": "http://127.0.0.1:1"},
                                    capture_output=True,
                                    timeout=8,
                                )
                                self.assertEqual(run.returncode == 0, index == 0, run.stderr)
                                self.assertEqual(server.requests, ["/health/ready"])
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
