"""Regression coverage for the Console embedded in RustFS distributions."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import io
import zipfile

import console_assets


class ConsoleAssetsTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        (self.root / "index.html").write_text("<html></html>")
        self.chunks = self.root / "_next/static/chunks"
        self.chunks.mkdir(parents=True)
        (self.chunks / "client.js").write_text('"/rustfs/admin/v5/apiCapabilities";"/rustfs/admin/v5/account:checkPermissions"')
        (self.chunks / "login.js").write_text('"/rustfs/admin/auth/v5/oidc"')

    def test_failed_replacement_keeps_previous_export(self):
        destination = self.root / "static"
        destination.mkdir()
        previous = destination / "index.html"
        previous.write_text("previous")
        pin = {"url": "test", "sha256": "a" * 64}
        with patch.object(console_assets, "install_release") as install:
            with self.assertRaisesRegex(ValueError, "forced update"):
                console_assets.prepare(destination, pin)
            install.assert_not_called()
            with self.assertRaisesRegex(ValueError, "missing index"):
                console_assets.prepare(destination, pin, replace=True)
            self.assertEqual(previous.read_text(), "previous")
            self.assertEqual(list(self.root.glob("console-backup-*")), [])

    def test_explicit_tag_cannot_select_a_different_release(self):
        with patch.object(console_assets.candidate, "command", return_value="{}"), \
                patch.object(console_assets.candidate, "console_asset", return_value={"tag": "v1.0.1"}):
            with self.assertRaisesRegex(ValueError, "differs from"):
                console_assets.published("1.0.0")
            self.assertEqual(console_assets.published("1.0.1"), {"tag": "v1.0.1"})

    def test_split_v5_export(self):
        console_assets.check_assets(self.root)

    def test_legacy_chunks_rejected_even_alongside_v5(self):
        for path in ("/rustfs/admin/v3", "/rustfs/admin/v4/runtime/capabilities", "/minio/admin/v3/info"):
            with self.subTest(path=path):
                (self.chunks / "stale.js").write_text(f'fetch("{path}")')
                with self.assertRaisesRegex(ValueError, "legacy Admin"):
                    console_assets.check_assets(self.root)

    def test_incomplete_build_cannot_pass(self):
        (self.chunks / "login.js").unlink()
        with self.assertRaisesRegex(ValueError, "missing required"):
            console_assets.check_assets(self.root)
        (self.root / "index.html").unlink()
        with self.assertRaisesRegex(ValueError, "missing index"):
            console_assets.check_assets(self.root)

    def test_never_overlays_an_existing_export(self):
        with self.assertRaisesRegex(ValueError, "existing"):
            console_assets.build(self.root, commit=console_assets.CONSOLE)
        self.assertTrue((self.chunks / "client.js").is_file())

    def test_selects_console_for_the_requested_source(self):
        for data, expected in [(b"pub admin_legacy_on_s3: Option<bool>", True), (b"pub console_enable: bool", False)]:
            with patch("subprocess.check_output", return_value=data) as show:
                self.assertIs(console_assets.supports_v5("d" * 40), expected)
                show.assert_called_once_with(["git", "show", "d" * 40 + ":rustfs/src/config/cli.rs"])
        with self.assertRaises(ValueError):
            console_assets.supports_v5("main")

    def test_historical_package_must_match_the_frozen_digest(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("index.html", "historic")
        data = buffer.getvalue()
        dest = self.root / "historical"
        with patch("urllib.request.urlopen", return_value=io.BytesIO(data)), self.assertRaisesRegex(ValueError, "digest"):
            console_assets.install_release(dest, console_assets.HISTORICAL_URL, console_assets.HISTORICAL_SHA256)
        self.assertFalse(dest.exists())
        with patch("urllib.request.urlopen", return_value=io.BytesIO(data)), patch.object(
                console_assets, "HISTORICAL_SHA256", console_assets.hashlib.sha256(data).hexdigest()):
            console_assets.install_release(dest, console_assets.HISTORICAL_URL, console_assets.HISTORICAL_SHA256)
        self.assertEqual((dest / "index.html").read_text(), "historic")

    def test_development_pin_is_an_exact_console_commit(self):
        lock = {"schema": 2, "commit": "a" * 40}
        parse = console_assets.candidate.console_from_lock
        self.assertEqual(parse(lock), {"commit": lock["commit"]})
        for change in ({"commit": "main"}, {"commit": "a" * 39}, {"tag": "v1.2.3"}, {"schema": 2.0}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                parse(dict(lock, **change))
