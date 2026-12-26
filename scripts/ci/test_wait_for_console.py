# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0

from http.server import BaseHTTPRequestHandler, HTTPServer
import threading
import unittest
from unittest.mock import patch

import wait_for_console as readiness


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.paths.append(self.path)
        status, media, body, headers = self.server.reply
        self.send_response(status)
        self.send_header("Content-Type", media)
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


class ConsoleReadinessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.http = HTTPServer(("127.0.0.1", 0), Handler)
        cls.addClassCleanup(cls.http.server_close)
        threading.Thread(target=cls.http.serve_forever, daemon=True).start()
        cls.addClassCleanup(cls.http.shutdown)
        cls.url = readiness.endpoint("ADMIN_URL", f"http://127.0.0.1:{cls.http.server_port}")

    def test_external_requires_explicit_data_origin(self):
        env = {"CONSOLE_URL": "https://ui.test/console"}
        with self.assertRaisesRegex(SystemExit, "s3_url"):
            readiness.targets(env)
        for bad in ("https://host/bucket", "https://user@host", "https://host?to=other", "file:///tmp", "http://host:70000"):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                readiness.targets(dict(env, S3_URL=bad))

    def test_paths_match_playwright_and_admin_can_be_separate(self):
        env = {"CONSOLE_URL": "https://ui.test", "S3_URL": "https://data.test/"}
        self.assertEqual(readiness.targets(env)[-1][-1], "/rustfs/console/")
        env["CONSOLE_URL"] += "/tools/ui/"
        self.assertEqual(readiness.targets(env)[1][1].hostname, "ui.test")
        env["ADMIN_URL"] = "https://manage.test:9443"
        self.assertEqual([(url.netloc, path) for _, url, path in readiness.targets(env)], [
            ("data.test", "/health/ready"), ("manage.test:9443", "/health/ready"), ("ui.test", "/tools/ui/"),
        ])
        self.assertEqual(readiness.targets(dict(env, CONSOLE_BASE_PATH="/"))[-1][-1], "/")
        with self.assertRaises(SystemExit):
            readiness.targets(dict(env, CONSOLE_BASE_PATH="//unexpected.test"))

    def probe(self, name, body, media="application/json", status=200, **headers):
        self.http.paths = []
        self.http.reply = (status, media, body, headers)
        ok = readiness.readiness_error(name, self.url, "/check") is None
        self.assertEqual(self.http.paths, ["/check"])
        return ok

    def test_probe_cannot_confuse_management_and_data_or_follow_redirects(self):
        data = b'{"ready":true,"status":"ok"}'
        admin = b'{"ready":true}'
        headers = {"Cache-Control": "no-store"}
        self.assertTrue(self.probe("S3", data))
        self.assertTrue(self.probe("management", admin, **headers))
        self.assertFalse(self.probe("S3", admin, **headers))
        self.assertFalse(self.probe("management", data, **headers))
        self.assertFalse(self.probe("management", admin))
        self.assertFalse(self.probe("management", admin, **{"Cache-Control": "public, max-age=60"}))
        self.assertFalse(self.probe("management", admin, Age="30", **headers))
        self.assertFalse(self.probe("management", b'{"ready":false}', **headers))
        self.assertFalse(self.probe("management", b'{"ready":"true"}', **headers))
        self.assertFalse(self.probe("management", b"<html/>", "text/html", **headers))
        self.assertFalse(self.probe("S3", data, status=302, Location="/landing"))

    def test_console_checks_the_static_entry(self):
        script = b'<title>RustFS</title><script src="/rustfs/console/_next/static/chunks/main.js"></script>'
        self.assertTrue(self.probe("Console", script, "text/html; charset=utf-8"))
        self.assertFalse(self.probe("Console", script, "application/json"))
        self.assertFalse(self.probe("Console", b"<html>Gateway login</html>", "text/html"))
        self.assertFalse(self.probe("Console", script.replace(b"RustFS", b"Gateway"), "text/html"))

    def test_never_succeeds_after_only_data_is_ready(self):
        env = {"S3_URL": "http://data.test", "CONSOLE_URL": "http://ui.test"}
        for replies, missing in [([None, "offline"], "management"), ([None, None, "offline"], "Console")]:
            with patch.object(readiness, "readiness_error", side_effect=replies), self.assertRaisesRegex(SystemExit, missing):
                readiness.wait(env, timeout=0)
