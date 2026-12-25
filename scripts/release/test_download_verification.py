#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for release download signature verification."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
VERIFY = ROOT / "scripts" / "release" / "verify_release_asset.sh"
DOWNLOAD_RC = ROOT / "scripts" / "download_rc.sh"


FAKE_CURL = """#!/bin/sh
out=""
url=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    -o) out="$2"; shift 2 ;;
    -*) shift ;;
    *) url="$1"; shift ;;
  esac
done
if [ -n "${FAKE_CURL_MISSING:-}" ]; then
  case "$url" in
    *"${FAKE_CURL_MISSING}"*) echo "curl: (22) 404 $url" >&2; exit 22 ;;
  esac
fi
case "$url" in
  https://api.github.com/repos/rustfs/cli/releases/latest) name="api-latest.json" ;;
  https://api.github.com/repos/rustfs/cli/releases/tags/*) name="api-tag.json" ;;
  */SHA256SUMS) name="SHA256SUMS" ;;
  */SHA256SUMS.sigstore.json) name="SHA256SUMS.sigstore.json" ;;
  *cosign-linux-*) name="cosign-bin" ;;
  *.tar.gz) name="rc.tar.gz" ;;
  *.zip) name="rustfs.zip" ;;
  *) echo "unexpected URL: $url" >&2; exit 1 ;;
esac
if [ -n "$out" ]; then
  cp "${FAKE_CURL_ROOT}/${name}" "${out}"
else
  cat "${FAKE_CURL_ROOT}/${name}"
fi
"""

FAKE_COSIGN = """#!/bin/sh
printf '%s\\n' "$*" >> "${FAKE_COSIGN_LOG}"
if [ -n "${FAKE_COSIGN_FAIL:-}" ]; then exit 1; fi
exit 0
"""


class DownloadVerificationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.fake_bin = self.root / "bin"
        self.fake_bin.mkdir()
        for name, body in (("curl", FAKE_CURL), ("cosign", FAKE_COSIGN)):
            path = self.fake_bin / name
            path.write_text(body)
            path.chmod(0o755)
        self.fixtures = self.root / "fixtures"
        self.fixtures.mkdir()
        self.cosign_log = self.root / "cosign.log"

    def env(self, **extra):
        env = dict(os.environ)
        env["PATH"] = f"{self.fake_bin}{os.pathsep}{env.get('PATH', '')}"
        env["FAKE_CURL_ROOT"] = str(self.fixtures)
        env["FAKE_COSIGN_LOG"] = str(self.cosign_log)
        env.pop("COSIGN_BIN", None)
        env.update(extra)
        return env

    def run_verify(self, tag, asset, **extra):
        return subprocess.run(
            ["sh", str(VERIFY), tag, asset],
            capture_output=True,
            text=True,
            env=self.env(**extra),
            check=False,
        )

    def test_pinned_legacy_release_and_unknown_asset(self):
        ok = self.run_verify("1.1.0", "rustfs-linux-x86_64-musl-v1.1.0.zip")
        self.assertEqual(ok.returncode, 0, ok.stderr)
        self.assertEqual(ok.stdout.strip(), "13774255d281bd54e0b8d44c63dc9e6923b64fe347eedfd23a2177733a108018")

        latest_alias = self.run_verify("1.1.0", "rustfs-linux-x86_64-musl-latest.zip")
        self.assertEqual(latest_alias.returncode, 0, latest_alias.stderr)
        self.assertEqual(latest_alias.stdout, ok.stdout)

        bad = self.run_verify("1.1.0", "rustfs-1.1.0.tgz")
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("not a pinned pre-signing artifact", bad.stderr)

        bad_tag = self.run_verify("../evil", "rustfs-linux-x86_64-musl-v1.1.0.zip")
        self.assertNotEqual(bad_tag.returncode, 0)
        self.assertIn("Invalid release tag", bad_tag.stderr)

    def test_signed_release_verifies_bundle_and_reads_signed_digest(self):
        digest = "a" * 64
        (self.fixtures / "SHA256SUMS").write_text(f"{digest}  rustfs-linux-x86_64-musl-v2.0.0.zip\n")
        (self.fixtures / "SHA256SUMS.sigstore.json").write_text("{}")
        result = self.run_verify("2.0.0", "rustfs-linux-x86_64-musl-v2.0.0.zip")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), digest)
        log = self.cosign_log.read_text()
        self.assertIn("verify-blob", log)
        self.assertIn("--bundle", log)
        self.assertIn("https://github.com/rustfs/rustfs/.github/workflows/release-complete.yml@refs/heads/main", log)
        self.assertIn("https://token.actions.githubusercontent.com", log)

    def test_signed_release_fails_closed(self):
        (self.fixtures / "SHA256SUMS").write_text(f"{'b' * 64}  rustfs-linux-x86_64-musl-v2.0.0.zip\n")
        (self.fixtures / "SHA256SUMS.sigstore.json").write_text("{}")
        for tag, asset in [
            ("2.0.0", "rustfs-linux-x86_64-musl-latest.zip"),
            ("2.0.0", "rustfs-linux-x86_64-musl-v2.0.1.zip"),
            ("v2.0.0", "rustfs-linux-aarch64-gnu-v2.0.1.zip"),
        ]:
            replay = self.run_verify(tag, asset)
            self.assertNotEqual(replay.returncode, 0, f"{tag} {asset}")
            self.assertIn("does not match release", replay.stderr)
        for bad_tag in [".", "-2.0.0", ".hidden", "v1..2"]:
            invalid = self.run_verify(bad_tag, "rustfs-linux-x86_64-musl-v2.0.0.zip")
            self.assertNotEqual(invalid.returncode, 0)
            self.assertIn("Invalid release tag", invalid.stderr)

        missing = self.run_verify("2.0.0", "rustfs-linux-x86_64-musl-v2.0.0.zip", FAKE_CURL_MISSING="SHA256SUMS.sigstore.json")
        self.assertNotEqual(missing.returncode, 0)

        (self.fixtures / "SHA256SUMS.sigstore.json").write_text("{}")
        bad_sig = self.run_verify("2.0.0", "rustfs-linux-x86_64-musl-v2.0.0.zip", FAKE_COSIGN_FAIL="1")
        self.assertNotEqual(bad_sig.returncode, 0)

        absent = self.run_verify("2.0.0", "rustfs-linux-x86_64-musl-v9.9.9.zip")
        self.assertNotEqual(absent.returncode, 0)

        (self.fixtures / "SHA256SUMS").write_text("not-a-digest  rustfs-linux-x86_64-musl-v2.0.0.zip\n")
        malformed = self.run_verify("2.0.0", "rustfs-linux-x86_64-musl-v2.0.0.zip")
        self.assertNotEqual(malformed.returncode, 0)

    def write_cli_archive(self, asset_name):
        payload = self.root / "rc"
        payload.write_text("#!/bin/sh\necho rc\n")
        archive = self.fixtures / "rc.tar.gz"
        with tarfile.open(archive, "w:gz") as handle:
            handle.add(payload, arcname="rc")
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        return digest, asset_name

    def write_cli_release(self, tag, asset_name, digest):
        api = {
            "tag_name": tag,
            "assets": [{"name": asset_name, "browser_download_url": f"https://example.invalid/{asset_name}", "digest": f"sha256:{digest}"}],
        }
        (self.fixtures / "api-latest.json").write_text(json.dumps(api))
        (self.fixtures / "api-tag.json").write_text(json.dumps(api))

    def test_cli_signed_release_verifies_checksums_before_extracting(self):
        if shutil.which("jq") is None:
            self.skipTest("jq is required for download_rc.sh")
        asset = "rustfs-cli-linux-amd64-gnu-v9.9.9.tar.gz"
        digest, _ = self.write_cli_archive(asset)
        self.write_cli_release("v9.9.9", asset, digest)
        (self.fixtures / "SHA256SUMS").write_text(f"{digest}  {asset}\n")
        (self.fixtures / "SHA256SUMS.sigstore.json").write_text("{}")
        output = self.root / "out-rc"
        result = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "v9.9.9", str(output)],
            capture_output=True,
            text=True,
            env=self.env(),
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(output.read_text().startswith("#!/bin/sh"))
        log = self.cosign_log.read_text()
        self.assertIn("--certificate-identity-regexp", log)
        self.assertIn("release\\.yml@refs/(tags/v9\\.9\\.9|heads/main)$", log)
        self.assertIn("https://token.actions.githubusercontent.com", log)

    def test_cli_fails_closed_on_missing_bundle_or_digest_mismatch(self):
        if shutil.which("jq") is None:
            self.skipTest("jq is required for download_rc.sh")
        asset = "rustfs-cli-linux-amd64-v0.1.40.tar.gz"
        digest, _ = self.write_cli_archive(asset)
        self.write_cli_release("v0.1.40", asset, digest)
        output = self.root / "out-rc"
        mismatch = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "musl", "v0.1.40", str(output)],
            capture_output=True,
            text=True,
            env=self.env(),
            check=False,
        )
        self.assertNotEqual(mismatch.returncode, 0, "legacy digest pin must reject a mismatched archive")

        asset2 = "rustfs-cli-linux-amd64-gnu-v9.9.9.tar.gz"
        digest2, _ = self.write_cli_archive(asset2)
        self.write_cli_release("v9.9.9", asset2, digest2)
        (self.fixtures / "SHA256SUMS").write_text(f"{digest2}  {asset2}\n")
        missing = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "v9.9.9", str(output)],
            capture_output=True,
            text=True,
            env=self.env(FAKE_CURL_MISSING="SHA256SUMS.sigstore.json"),
            check=False,
        )
        self.assertNotEqual(missing.returncode, 0)

        (self.fixtures / "SHA256SUMS.sigstore.json").write_text("{}")
        (self.fixtures / "SHA256SUMS").write_text(f"{digest2}  {asset2}\n")
        self.write_cli_release("v9.9.9", asset2, "c" * 64)
        api_mismatch = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "v9.9.9", str(output)],
            capture_output=True,
            text=True,
            env=self.env(),
            check=False,
        )
        self.assertNotEqual(api_mismatch.returncode, 0, "API digest must match the verified SHA256SUMS digest")
        self.assertIn("does not match the verified digest", api_mismatch.stderr)

        self.write_cli_release("v9.9.9", asset2, digest2)
        bad_signature = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "v9.9.9", str(output)],
            capture_output=True,
            text=True,
            env=self.env(FAKE_COSIGN_FAIL="1"),
            check=False,
        )
        self.assertNotEqual(bad_signature.returncode, 0, "failing Cosign verification must stop the download")

    def write_host_uname(self, system, machine):
        path = self.fake_bin / "uname"
        path.write_text(
            "#!/bin/sh\n"
            'case "$1" in\n'
            f"  -s) echo {system} ;;\n"
            f"  -m) echo {machine} ;;\n"
            "  *) exit 1 ;;\n"
            "esac\n"
        )
        path.chmod(0o755)

    def test_cli_rejects_untrusted_or_mismatched_tags(self):
        if shutil.which("jq") is None:
            self.skipTest("jq is required for download_rc.sh")
        output = self.root / "out-rc"

        (self.fixtures / "api-latest.json").write_text(
            json.dumps({"tag_name": "../evil)$|^\\S+$|^(", "assets": []})
        )
        latest = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "latest", str(output)],
            capture_output=True,
            text=True,
            env=self.env(),
            check=False,
        )
        self.assertNotEqual(latest.returncode, 0)
        self.assertIn("Invalid release tag", latest.stderr)
        self.assertFalse(self.cosign_log.exists())

        asset = "rustfs-cli-linux-amd64-gnu-v0.1.40.tar.gz"
        digest, _ = self.write_cli_archive(asset)
        self.write_cli_release("v0.1.40", asset, digest)
        mismatch = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "v9.9.9", str(output)],
            capture_output=True,
            text=True,
            env=self.env(),
            check=False,
        )
        self.assertNotEqual(mismatch.returncode, 0)
        self.assertIn("does not match requested", mismatch.stderr)

        invalid = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "v9.9.9/../bad", str(output)],
            capture_output=True,
            text=True,
            env=self.env(),
            check=False,
        )
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIn("Invalid release tag", invalid.stderr)

        empty = subprocess.run(
            ["sh", str(DOWNLOAD_RC), "amd64", "gnu", "", str(output)],
            capture_output=True,
            text=True,
            env=self.env(),
            check=False,
        )
        self.assertNotEqual(empty.returncode, 0)
        self.assertIn("Release tag must not be empty", empty.stderr)
        for tag in [".", ".hidden", "-9.9.9"]:
            rejected = subprocess.run(
                ["sh", str(DOWNLOAD_RC), "amd64", "gnu", tag, str(output)],
                capture_output=True,
                text=True,
                env=self.env(),
                check=False,
            )
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("Invalid release tag", rejected.stderr)
        self.assertFalse(self.cosign_log.exists())

    def test_cli_cosign_download_uses_host_arch(self):
        if shutil.which("jq") is None:
            self.skipTest("jq is required for download_rc.sh")
        output = self.root / "out-rc"
        for host_machine, target_arch, libc, expected_asset in [
            ("x86_64", "arm64", "gnu", "cosign-linux-amd64"),
            ("aarch64", "amd64", "gnu", "cosign-linux-arm64"),
        ]:
            asset = f"rustfs-cli-linux-{target_arch}-{libc}-v9.9.9.tar.gz"
            digest, _ = self.write_cli_archive(asset)
            self.write_cli_release("v9.9.9", asset, digest)
            self.write_host_uname("Linux", host_machine)
            cosign = self.fake_bin / "cosign"
            hidden = self.fake_bin / "cosign.hidden"
            cosign.rename(hidden)
            try:
                result = subprocess.run(
                    ["sh", str(DOWNLOAD_RC), target_arch, libc, "v9.9.9", str(output)],
                    capture_output=True,
                    text=True,
                    env=self.env(FAKE_CURL_MISSING=expected_asset),
                    check=False,
                )
            finally:
                hidden.rename(cosign)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(expected_asset, result.stderr)


if __name__ == "__main__":
    unittest.main()
