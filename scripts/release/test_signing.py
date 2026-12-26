#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Offline contract tests for keyless release signing and attestations."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import candidate as c
import pipeline
import publish
import signing
from test_candidate import inputs


FAKE_COSIGN = r'''#!{python}
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

log_path = Path(os.environ["FAKE_COSIGN_LOG"])
state_path = Path(os.environ["FAKE_COSIGN_STATE"])
args = sys.argv[1:]
state = json.loads(state_path.read_text()) if state_path.exists() else {{"signatures": [], "attestations": []}}
entry = {{"args": args}}
if args:
    command = args[0]
    if command in ("verify", "verify-attestation", "verify-blob"):
        identity = args[args.index("--certificate-identity") + 1] if "--certificate-identity" in args else None
        issuer = args[args.index("--certificate-oidc-issuer") + 1] if "--certificate-oidc-issuer" in args else None
        entry.update(identity=identity, issuer=issuer)
        if os.environ.get("FAKE_COSIGN_VERIFY_ERROR"):
            entry["error"] = os.environ["FAKE_COSIGN_VERIFY_ERROR"]
            with log_path.open("a") as stream:
                stream.write(json.dumps(entry) + "\n")
            print(entry["error"], file=sys.stderr)
            raise SystemExit(1)
    if command == "sign-blob":
        bundle = Path(args[args.index("--bundle") + 1])
        blob = Path(args[-1])
        payload = json.dumps({{"blob": blob.name, "sha256": hashlib.sha256(blob.read_bytes()).hexdigest()}})
        entry["payload"] = payload
        with log_path.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        if os.environ.get("FAKE_COSIGN_FAIL_SIGN"):
            print("fixture signing failure", file=sys.stderr)
            raise SystemExit(1)
        bundle.write_text(payload)
        raise SystemExit(0)
    if command == "verify-blob":
        bundle = Path(args[args.index("--bundle") + 1])
        blob = Path(args[-1])
        if bundle.is_file():
            try:
                payload = json.loads(bundle.read_text())
            except ValueError:
                payload = {{}}
            if payload.get("blob") == blob.name and payload.get("sha256") == hashlib.sha256(blob.read_bytes()).hexdigest():
                with log_path.open("a") as stream:
                    stream.write(json.dumps(entry) + "\n")
                raise SystemExit(0)
        with log_path.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        print("fixture signature verification failed", file=sys.stderr)
        raise SystemExit(1)
    if command == "sign":
        reference = args[-1]
        entry["reference"] = reference
        if reference not in state["signatures"]:
            state["signatures"].append(reference)
        state_path.write_text(json.dumps(state))
        with log_path.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        raise SystemExit(0)
    if command == "attest":
        reference = args[-1]
        predicate_type = args[args.index("--type") + 1]
        predicate = Path(args[args.index("--predicate") + 1])
        payload = predicate.read_text()
        entry.update(reference=reference, predicate_type=predicate_type,
                     predicate_sha256=hashlib.sha256(payload.encode()).hexdigest())
        key = [reference, predicate_type]
        if key not in state["attestations"]:
            state["attestations"].append(key)
        state_path.write_text(json.dumps(state))
        with log_path.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        raise SystemExit(0)
    if command == "verify":
        reference = args[-1]
        entry["reference"] = reference
        with log_path.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        if reference in state["signatures"]:
            raise SystemExit(0)
        print("Error: no signatures found", file=sys.stderr)
        raise SystemExit(1)
    if command == "verify-attestation":
        reference = args[-1]
        predicate_type = args[args.index("--type") + 1]
        key = [reference, predicate_type]
        entry.update(reference=reference, predicate_type=predicate_type)
        with log_path.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        if key in state["attestations"]:
            raise SystemExit(0)
        if os.environ.get("FAKE_COSIGN_ATTESTATION_VERIFY_ERROR"):
            print(os.environ["FAKE_COSIGN_ATTESTATION_VERIFY_ERROR"], file=sys.stderr)
            raise SystemExit(1)
        if reference in state["signatures"]:
            print("Error: none of the attestations matched the predicate type: " + predicate_type, file=sys.stderr)
            raise SystemExit(1)
        print("Error: no matching attestations: ", file=sys.stderr)
        raise SystemExit(1)
with log_path.open("a") as stream:
    stream.write(json.dumps(entry) + "\n")
print("unexpected fake cosign invocation", file=sys.stderr)
raise SystemExit(2)
'''


class FakeCosign:
    def __init__(self, root):
        self.root = Path(root)
        self.binary = self.root / "cosign"
        self.binary.write_text(FAKE_COSIGN.format(python=sys.executable))
        self.binary.chmod(0o755)
        self.state = self.root / "cosign-state.json"
        self.log = self.root / "cosign-log.jsonl"

    def environment(self, **extra):
        return dict(os.environ, COSIGN_BIN=str(self.binary), FAKE_COSIGN_STATE=str(self.state),
                    FAKE_COSIGN_LOG=str(self.log), **extra)

    def entries(self):
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text().splitlines() if line]

    def commands(self, command):
        return [entry for entry in self.entries() if entry["args"][0] == command]

    def state_value(self):
        if not self.state.exists():
            return {"signatures": [], "attestations": []}
        return json.loads(self.state.read_text())


def image_fixture(directory, version="1.2.3"):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    for variant, digest in (("musl", "a" * 64), ("gnu", "b" * 64)):
        (directory / f"image-{variant}.json").write_text(json.dumps({"digest": "sha256:" + digest}) + "\n")
    statement = {
        "_type": "https://in-toto.io/Statement/v1",
        "subject": [{"name": "archive.zip", "digest": {"sha256": "c" * 64}}],
        "predicateType": signing.PROVENANCE_PREDICATE_TYPE,
        "predicate": {
            "buildDefinition": {"buildType": "fixture", "externalParameters": {"version": version}},
            "runDetails": {"builder": {"id": "https://github.com/rustfs/rustfs/actions"}},
        },
    }
    (directory / f"rustfs-{version}.provenance.json").write_text(json.dumps(statement, indent=2, sort_keys=True) + "\n")
    (directory / f"rustfs-{version}.sbom.cdx.json").write_text(json.dumps(
        {"bomFormat": "CycloneDX", "specVersion": "1.6", "serialNumber": "urn:uuid:fixture", "components": []}, indent=2, sort_keys=True) + "\n")
    return statement


class InstallerPinTests(unittest.TestCase):
    def test_cosign_installer_and_recipe_pin_the_linux_release(self):
        script = (c.ROOT / "scripts/release/install_cosign.sh").read_text()
        self.assertIn('version="v3.1.7"', script)
        self.assertIn('sha256="51c91de4d1a42872db0067b48518175e8cb08f6c1d53c21bdc8cb1c552f53afe"', script)
        self.assertIn('releases/download/${version}/cosign-linux-amd64', script)
        self.assertIn('arm64_sha256="c84ae4e7cf6e53144927a255cc74f160d737d916332d2e78eec681ec33b90977"', script)
        self.assertIn('releases/download/${version}/cosign-linux-arm64', script)
        self.assertIn("scripts/release/signing.py", c.RECIPE_PATHS)
        self.assertIn("scripts/release/install_cosign.sh", c.RECIPE_PATHS)


class ReleaseAssetSigningTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.directory = self.root / "sealed"
        self.directory.mkdir()
        for name in signing.release_asset_names("1.2.3"):
            (self.directory / name).write_text(name + "\n")
        self.fake = FakeCosign(self.root)

    def test_signs_finalized_assets_and_reuses_only_verified_bundles(self):
        with patch.dict(os.environ, self.fake.environment()):
            signing.sign_release_assets(self.directory, "1.2.3")
            self.assertEqual(len(self.fake.commands("sign-blob")), 3)
            self.assertEqual(len(self.fake.commands("verify-blob")), 3)
            for name in signing.release_asset_names("1.2.3"):
                bundle = self.directory / f"{name}.sigstore.json"
                self.assertTrue(bundle.is_file())
                self.assertEqual(json.loads(bundle.read_text())["blob"], name)
            for entry in self.fake.commands("sign-blob"):
                self.assertIn("--yes", entry["args"])
                self.assertIn("--bundle", entry["args"])
            for entry in self.fake.commands("verify-blob"):
                self.assertEqual(entry["identity"], signing.ASSET_SIGNING_IDENTITY)
                self.assertEqual(entry["issuer"], signing.OIDC_ISSUER)

            signing.sign_release_assets(self.directory, "1.2.3")
            self.assertEqual(len(self.fake.commands("sign-blob")), 3)
            self.assertEqual(len(self.fake.commands("verify-blob")), 6)

            signing.verify_release_assets(self.directory, "1.2.3")
            self.assertEqual(len(self.fake.commands("verify-blob")), 9)

            (self.directory / "SHA256SUMS").write_text("tampered\n")
            with self.assertRaisesRegex(ValueError, "verify-blob"):
                signing.verify_release_assets(self.directory, "1.2.3")
            with self.assertRaisesRegex(ValueError, "verify-blob"):
                signing.sign_release_assets(self.directory, "1.2.3")
            self.assertEqual(len(self.fake.commands("sign-blob")), 3)

    def test_missing_asset_or_bundle_is_rejected_before_signing(self):
        (self.directory / "rustfs-1.2.3.sbom.cdx.json").unlink()
        with patch.dict(os.environ, self.fake.environment()):
            with self.assertRaisesRegex(ValueError, "missing release asset"):
                signing.sign_release_assets(self.directory, "1.2.3")
            with self.assertRaisesRegex(ValueError, "missing release asset signature"):
                signing.verify_release_assets(self.directory, "1.2.3")
            self.assertEqual(self.fake.commands("sign-blob"), [])


class ImageSigningTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.directory = self.root / "sealed"
        self.statement = image_fixture(self.directory)
        self.fake = FakeCosign(self.root)

    def refs(self):
        return [f"{registry}@sha256:{digest}" for digest in ("a" * 64, "b" * 64)
                for registry in publish.REGISTRIES]

    def test_signs_and_attests_every_registry_digest_once(self):
        expected_predicate = json.dumps(self.statement["predicate"], indent=2, sort_keys=True) + "\n"
        expected_sbom = c.file_digest(self.directory / "rustfs-1.2.3.sbom.cdx.json")
        with patch.dict(os.environ, self.fake.environment()):
            signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
            self.assertEqual(sorted(entry["reference"] for entry in self.fake.commands("sign")), sorted(self.refs()))
            attestations = self.fake.commands("attest")
            self.assertEqual(len(attestations), 12)
            self.assertEqual({entry["reference"] for entry in attestations}, set(self.refs()))
            for entry in attestations:
                expected = (hashlib.sha256(expected_predicate.encode()).hexdigest()
                            if entry["predicate_type"] == "slsaprovenance1" else expected_sbom)
                self.assertEqual(entry["predicate_sha256"], expected)
            for entry in self.fake.commands("verify") + self.fake.commands("verify-attestation"):
                self.assertEqual(entry["identity"], signing.IMAGE_SIGNING_IDENTITY)
                self.assertEqual(entry["issuer"], signing.OIDC_ISSUER)
                self.assertIn("--output", entry["args"])
            state = self.fake.state_value()
            self.assertEqual(len(state["signatures"]), 6)
            self.assertEqual(len(state["attestations"]), 12)

            before = {command: len(self.fake.commands(command)) for command in ("sign", "attest", "verify", "verify-attestation")}
            signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
            self.assertEqual(len(self.fake.commands("sign")), before["sign"])
            self.assertEqual(len(self.fake.commands("attest")), before["attest"])
            self.assertEqual(len(self.fake.commands("verify")), before["verify"] + 6)
            self.assertEqual(len(self.fake.commands("verify-attestation")), before["verify-attestation"] + 12)

    def test_verify_only_fails_closed_without_creating(self):
        with patch.dict(os.environ, self.fake.environment()):
            with self.assertRaisesRegex(ValueError, "no matching signature"):
                signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=False)
            self.assertEqual(self.fake.commands("sign"), [])
            self.assertEqual(self.fake.commands("attest"), [])

    def test_partial_existing_state_only_creates_missing_attestations(self):
        state = {"signatures": self.refs(), "attestations": []}
        self.fake.state.write_text(json.dumps(state))
        with patch.dict(os.environ, self.fake.environment()):
            signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
        self.assertEqual(self.fake.commands("sign"), [])
        self.assertEqual(len(self.fake.commands("attest")), 12)

    def test_verification_errors_do_not_trigger_new_signatures(self):
        with patch.dict(os.environ, self.fake.environment(FAKE_COSIGN_VERIFY_ERROR="unauthorized")):
            with self.assertRaisesRegex(ValueError, "unauthorized"):
                signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
        self.assertEqual(self.fake.commands("sign"), [])
        self.assertEqual(self.fake.commands("attest"), [])

    def test_wrapped_attestation_verification_error_fails_closed_without_creating(self):
        self.fake.state.write_text(json.dumps({"signatures": self.refs(), "attestations": []}))
        with patch.dict(os.environ, self.fake.environment(
                FAKE_COSIGN_ATTESTATION_VERIFY_ERROR="Error: no matching attestations: certificate identity mismatch")):
            with self.assertRaisesRegex(ValueError, "certificate identity mismatch"):
                signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
        self.assertEqual(self.fake.commands("attest"), [])

    def test_empty_no_matching_attestations_remains_absence(self):
        self.fake.state.write_text(json.dumps({"signatures": self.refs(), "attestations": []}))
        with patch.dict(os.environ, self.fake.environment(
                FAKE_COSIGN_ATTESTATION_VERIFY_ERROR="Error: no matching attestations: ")):
            signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
        self.assertEqual(len(self.fake.commands("attest")), 12)

    def test_invalid_digest_and_malformed_provenance_are_rejected(self):
        (self.directory / "image-musl.json").write_text(json.dumps({"digest": "sha256:short"}))
        with patch.dict(os.environ, self.fake.environment()):
            with self.assertRaisesRegex(ValueError, "invalid digest"):
                signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
        image_fixture(self.directory)
        provenance = self.directory / "rustfs-1.2.3.provenance.json"
        provenance.write_text(json.dumps({"predicateType": "https://example.invalid", "predicate": {}}))
        with patch.dict(os.environ, self.fake.environment()):
            with self.assertRaisesRegex(ValueError, "not a SLSA v1 statement"):
                signing.ensure_images(inputs(), self.directory, publish.REGISTRIES, allow_create=True)
        self.assertEqual(self.fake.commands("sign"), [])


class GitHubAttestationTests(unittest.TestCase):
    ABSENCE_404 = ("Error: HTTP 404: Not Found (https://api.github.com/repos/rustfs/rustfs/attestations/"
                   "sha256:" + "a" * 64 + "?per_page=30&predicate_type=https%3A%2F%2Fslsa.dev%2Fprovenance%2Fv1)")

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.directory = self.root / "sealed"
        self.statement = image_fixture(self.directory)
        self.output = self.root / "attestation"

    def command(self, returncode, stderr=""):
        return subprocess.CompletedProcess(["gh"], returncode, "", stderr)

    def test_prepares_predicate_subjects_and_conditional_outputs(self):
        gh_output = self.root / "github-output"
        gh_output.write_text("")
        observed = []
        def absent(args, **kwargs):
            observed.append(args)
            return self.command(1, self.ABSENCE_404)
        with patch.dict(os.environ, {"GITHUB_OUTPUT": str(gh_output)}), \
                patch.object(publish.subprocess, "run", side_effect=absent) as run:
            publish.emit_github_attestation_outputs(inputs(), self.directory, self.output)
        self.assertEqual(c.read_json(self.output / "provenance-predicate.json"), self.statement["predicate"])
        self.assertEqual((self.output / "subject-musl.txt").read_text(),
                         "a" * 64 + "  docker.io/rustfs/rustfs:1.2.3\n")
        self.assertEqual((self.output / "subject-gnu.txt").read_text(),
                         "b" * 64 + "  docker.io/rustfs/rustfs:1.2.3-glibc\n")
        self.assertEqual(gh_output.read_text().splitlines(), [
            "provenance_musl_needed=true", "provenance_gnu_needed=true",
            "sbom_musl_needed=true", "sbom_gnu_needed=true",
        ])
        self.assertEqual(run.call_count, 4)
        self.assertEqual({args[3] for args in observed}, {
            "oci://docker.io/rustfs/rustfs@sha256:" + "a" * 64,
            "oci://docker.io/rustfs/rustfs@sha256:" + "b" * 64,
        })
        self.assertEqual({args[args.index("--predicate-type") + 1] for args in observed},
                         {signing.PROVENANCE_PREDICATE_TYPE, signing.SBOM_PREDICATE_TYPE})
        for args in observed:
            self.assertEqual(args[:3], ["gh", "attestation", "verify"])
            self.assertEqual(args[args.index("--repo") + 1], "rustfs/rustfs")
            self.assertEqual(args[args.index("--cert-identity") + 1], signing.IMAGE_SIGNING_IDENTITY)
            self.assertEqual(args[args.index("--cert-oidc-issuer") + 1], signing.OIDC_ISSUER)

        gh_output.write_text("")
        def present(args, **kwargs):
            if args[3].endswith("a" * 64) and args[args.index("--predicate-type") + 1] == signing.PROVENANCE_PREDICATE_TYPE:
                return self.command(0)
            return self.command(1, self.ABSENCE_404)
        with patch.dict(os.environ, {"GITHUB_OUTPUT": str(gh_output)}), \
                patch.object(publish.subprocess, "run", side_effect=present):
            publish.emit_github_attestation_outputs(inputs(), self.directory, self.output)
        self.assertEqual(gh_output.read_text().splitlines(), [
            "provenance_musl_needed=false", "provenance_gnu_needed=true",
            "sbom_musl_needed=true", "sbom_gnu_needed=true",
        ])

    def test_requires_every_digest_and_predicate_attestation(self):
        with patch.object(publish.subprocess, "run", return_value=self.command(0)) as run:
            publish.verify_github_attestations(inputs(), self.directory)
        self.assertEqual(run.call_count, 4)

        def missing_gnu_sbom(args, **kwargs):
            if args[3].endswith("b" * 64) and args[args.index("--predicate-type") + 1] == signing.SBOM_PREDICATE_TYPE:
                return self.command(1, self.ABSENCE_404)
            return self.command(0)
        with patch.object(publish.subprocess, "run", side_effect=missing_gnu_sbom):
            with self.assertRaisesRegex(ValueError, "missing GitHub CycloneDX SBOM attestation for image-gnu digest"):
                publish.verify_github_attestations(inputs(), self.directory)

    def test_explicit_absence_is_distinguished_from_verification_errors(self):
        for message in (
            self.ABSENCE_404,
            "\nError: no attestations found\n",
            "✗ No attestations found for subject sha256:" + "a" * 64,
            "Error: no attestations found with predicate type: https://slsa.dev/provenance/v1",
        ):
            with self.subTest(message=message), \
                    patch.object(publish.subprocess, "run", return_value=self.command(1, message)):
                self.assertFalse(publish.github_attestation_present("sha256:" + "a" * 64, signing.PROVENANCE_PREDICATE_TYPE))
        for message in (
            "Error: no attestations were verified",
            "Error: no attestations found: certificate identity mismatch",
            "Error: HTTP 500: Internal Server Error",
            "Error: failed to fetch remote image: connection refused",
        ):
            with self.subTest(message=message), \
                    patch.object(publish.subprocess, "run", return_value=self.command(1, message)):
                with self.assertRaisesRegex(ValueError, "GitHub attestation verification failed"):
                    publish.github_attestation_present("sha256:" + "a" * 64, signing.PROVENANCE_PREDICATE_TYPE)

    def test_verification_error_fails_closed_without_partial_outputs(self):
        gh_output = self.root / "github-output"
        gh_output.write_text("")
        counter = {"calls": 0}
        def failing(args, **kwargs):
            counter["calls"] += 1
            return self.command(0) if counter["calls"] < 4 else self.command(1, "Error: no attestations were verified")
        with patch.dict(os.environ, {"GITHUB_OUTPUT": str(gh_output)}), \
                patch.object(publish.subprocess, "run", side_effect=failing):
            with self.assertRaisesRegex(ValueError, "GitHub attestation verification failed"):
                publish.emit_github_attestation_outputs(inputs(), self.directory, self.output)
        self.assertEqual(gh_output.read_text(), "")


class PromotionSigningTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.directory = self.root / "sealed"
        self.statement = image_fixture(self.directory)
        self.value = inputs()

    def test_publish_version_signs_before_finalize_and_never_finalizes_on_signing_failure(self):
        events = []
        with patch.object(publish, "ensure_tag", side_effect=lambda *a: events.append("tag")), \
                patch.object(publish, "release", return_value={"id": 7, "draft": True}) as release, \
                patch.object(publish, "github_assets", side_effect=lambda *a: events.append("assets")), \
                patch.object(publish, "r2_file", side_effect=lambda path, key: events.append("r2:" + key)), \
                patch.object(publish, "images", side_effect=lambda *a, **k: events.append("images")), \
                patch.object(publish.signing, "verify_release_assets", side_effect=lambda *a: events.append("verify-assets")), \
                patch.object(publish.signing, "ensure_images",
                             side_effect=lambda *a, **k: events.append("sign-images" if k.get("allow_create") else "verify-images")), \
                patch.object(publish, "verify_github_attestations", side_effect=lambda *a: events.append("verify-github")), \
                patch.object(publish, "api", side_effect=lambda *a, **k: events.append("PATCH") or {"id": 7, "draft": False}) as api:
            publish.publish_version(self.value, {"aliases": {}}, self.directory, "a" * 64,
                                    sign_images=True, require_github_attestations=False, undraft=False)
            self.assertNotIn("verify-github", events)
            api.assert_not_called()
            self.assertLess(events.index("verify-assets"), events.index("tag"))
            self.assertLess(events.index("images"), events.index("sign-images"))
            self.assertEqual(release.call_args.args[2], self.directory)

            events.clear()
            publish.publish_version(self.value, {"aliases": {}}, self.directory, "a" * 64,
                                    sign_images=False, require_github_attestations=True, undraft=True)
            self.assertNotIn("sign-images", events)
            self.assertIn("verify-images", events)
            self.assertLess(events.index("verify-github"), events.index("PATCH"))
            api.assert_called_once_with("repos/rustfs/rustfs/releases/7", "PATCH",
                                        {"draft": False, "prerelease": False, "make_latest": "false"})

        with patch.object(publish, "ensure_tag"), patch.object(publish, "release", return_value={"id": 7, "draft": True}), \
                patch.object(publish, "github_assets"), patch.object(publish, "r2_file"), \
                patch.object(publish, "images"), patch.object(publish.signing, "verify_release_assets"), \
                patch.object(publish.signing, "ensure_images", side_effect=ValueError("signing failed")), \
                patch.object(publish, "api") as api:
            with self.assertRaisesRegex(ValueError, "signing failed"):
                publish.publish_version(self.value, {"aliases": {}}, self.directory, "a" * 64,
                                        sign_images=True, undraft=True)
            api.assert_not_called()

    def test_finalize_requires_existing_signatures_and_github_attestations(self):
        with patch.object(publish, "publish_version") as version:
            publish.finalize(self.value, {"aliases": {}}, self.directory, "a" * 64)
        version.assert_called_once_with(self.value, {"aliases": {}}, self.directory, "a" * 64,
                                        sign_images=False, require_github_attestations=True, undraft=True)

    def test_asset_signatures_are_uploaded_to_r2_under_version_and_flat_prefixes(self):
        for name in signing.release_asset_names(self.value["version"]):
            (self.directory / name).write_text(name + "\n")
            (self.directory / f"{name}.sigstore.json").write_text("{}\n")
        (self.directory / "archive.zip").write_bytes(b"archive")
        keys = []
        with patch.object(publish, "ensure_tag"), patch.object(publish, "release", return_value={"id": 7, "draft": True}), \
                patch.object(publish, "github_assets"), \
                patch.object(publish, "r2_file", side_effect=lambda path, key: keys.append(key)), \
                patch.object(publish, "images"), patch.object(publish.signing, "verify_release_assets"), \
                patch.object(publish.signing, "ensure_images"), patch.object(publish, "api"):
            publish.publish_version(self.value, {"aliases": {}}, self.directory, "a" * 64,
                                    sign_images=False, undraft=False)
        self.assertIn("artifacts/rustfs/release/1.2.3/SHA256SUMS.sigstore.json", keys)
        self.assertIn("artifacts/rustfs/release/rustfs-1.2.3.provenance.json.sigstore.json", keys)
        self.assertIn("artifacts/rustfs/release/rustfs-1.2.3.sbom.cdx.json.sigstore.json", keys)
        self.assertIn("artifacts/rustfs/release/1.2.3/SHA256SUMS", keys)

    def test_main_finalize_reuses_loaded_seal_without_downloading(self):
        environment = {"R2_ENDPOINT": "endpoint", "R2_BUCKET": "bucket", "AWS_ACCESS_KEY_ID": "key",
                       "AWS_SECRET_ACCESS_KEY": "secret", "REGISTRY_AUTH_FILE": "auth.json"}
        seal = {"aliases": {}}
        current = {"id": 90}
        with patch.dict(os.environ, environment), \
                patch.object(sys, "argv", ["publish.py", "finalize", "--run-id", "80",
                                           "--digest", "a" * 64, "--directory", str(self.directory)]), \
                patch.object(publish.pipeline, "current_run", return_value=current), \
                patch.object(publish.pipeline, "get_run", return_value={"id": 80}) as get_run, \
                patch.object(publish, "verify_loaded", return_value=(self.value, seal, current)) as loaded, \
                patch.object(publish.c, "download_artifact") as download, \
                patch.object(publish, "finalize") as finalize, \
                patch.object(publish.c, "write_json") as write:
            publish.main()
        download.assert_not_called()
        get_run.assert_called_once_with(80, "release-complete.yml")
        loaded.assert_called_once_with(80, "a" * 64, self.directory, current, {"id": 80}, emit=False)
        finalize.assert_called_once_with(self.value, seal, self.directory, "a" * 64)
        write.assert_called_once()
        self.assertEqual(write.call_args.args[0], "publication.json")
        self.assertEqual(write.call_args.args[1]["stage"], "version")
        self.assertEqual(write.call_args.args[1]["publish_run_id"], 90)

    def test_main_version_promotes_without_undrafting_and_emits_attestation_inputs(self):
        environment = {"R2_ENDPOINT": "endpoint", "R2_BUCKET": "bucket", "AWS_ACCESS_KEY_ID": "key",
                       "AWS_SECRET_ACCESS_KEY": "secret", "REGISTRY_AUTH_FILE": "auth.json"}
        seal = {"aliases": {}}
        current = {"id": 90}
        with patch.dict(os.environ, environment), \
                patch.object(sys, "argv", ["publish.py", "version", "--run-id", "80",
                                           "--digest", "a" * 64, "--directory", str(self.directory)]), \
                patch.object(publish, "verify", return_value=(self.value, seal, current)), \
                patch.object(publish, "publish_version") as version, \
                patch.object(publish, "emit_github_attestation_outputs") as emit, \
                patch.object(publish.c, "write_json") as write:
            publish.main()
        version.assert_called_once_with(self.value, seal, self.directory, "a" * 64,
                                        sign_images=True, require_github_attestations=False, undraft=False)
        emit.assert_called_once_with(self.value, self.directory, publish.ATTESTATION_INPUTS)
        write.assert_not_called()

    def test_release_reuses_existing_draft_across_finalize_and_rejects_duplicates(self):
        state = {"releases": [], "created": 0, "notes": 0}
        calls = []
        def api_for(state):
            def api(path, method="GET", body=None, missing=False):
                calls.append((method, path))
                if "/releases/tags/" in path:
                    tag = path.rsplit("/", 1)[-1]
                    published = [item for item in state["releases"]
                                 if item.get("tag_name") == tag and not item.get("draft")]
                    return published[0] if published else None
                if "/releases?" in path and method == "GET":
                    query = path.split("?", 1)[1]
                    params = dict(part.split("=", 1) for part in query.split("&") if "=" in part)
                    page = int(params.get("page", "1"))
                    size = int(params.get("per_page", "100"))
                    return state["releases"][(page - 1) * size:page * size]
                if path.endswith("/generate-notes") and method == "POST":
                    state["notes"] += 1
                    return {"body": "Generated notes"}
                if path.endswith("/releases") and method == "POST":
                    state["created"] += 1
                    value = dict(body, id=state["created"])
                    state["releases"].append(value)
                    return value
                raise AssertionError((method, path, body))
            return api

        with patch.object(publish, "api", side_effect=api_for(state)):
            first = publish.release(self.value, "a" * 64, self.directory)
            second = publish.release(self.value, "a" * 64, self.directory)
        self.assertEqual(first["id"], 1)
        self.assertEqual(second["id"], 1)
        self.assertEqual(state["created"], 1)
        self.assertEqual(state["notes"], 1)
        self.assertTrue(any(path.endswith("/releases?per_page=100&page=1") for method, path in calls if method == "GET"))

        state["releases"].append(dict(state["releases"][0], id=2))
        with patch.object(publish, "api", side_effect=api_for(state)):
            with self.assertRaisesRegex(ValueError, "multiple GitHub releases"):
                publish.release(self.value, "a" * 64, self.directory)
        self.assertEqual(state["created"], 1)

        paged = {"releases": [{"id": index + 10, "tag_name": f"0.0.{index}", "draft": False, "body": ""}
                              for index in range(100)]
                 + [{"id": 500, "tag_name": "1.2.3", "draft": True,
                     "body": "Release manifest SHA-256: " + "a" * 64}], "created": 0, "notes": 0}
        with patch.object(publish, "api", side_effect=api_for(paged)):
            found = publish.release(self.value, "a" * 64, self.directory)
        self.assertEqual(found["id"], 500)
        self.assertEqual(paged["created"], 0)

    def test_release_notes_embed_digests_and_verification_commands(self):
        body = None
        def api(path, method="GET", payload=None, missing=False):
            nonlocal body
            if "/releases/tags/" in path:
                return None
            if "/releases?" in path and method == "GET":
                return []
            if path.endswith("/generate-notes"):
                return {"body": "Generated notes"}
            if path.endswith("/releases") and method == "POST":
                body = payload["body"]
                return {"id": 1, "draft": True, "body": body}
            raise AssertionError(path)
        with patch.object(publish, "api", side_effect=api):
            value = publish.release(self.value, "a" * 64, self.directory)
        self.assertEqual(value["id"], 1)
        self.assertIn("Generated notes", body)
        self.assertIn("Release manifest SHA-256: " + "a" * 64, body)
        self.assertIn("sha256:" + "a" * 64, body)
        self.assertIn("sha256:" + "b" * 64, body)
        self.assertIn("cosign verify --certificate-identity", body)
        self.assertIn("cosign verify-attestation --type slsaprovenance1", body)
        self.assertIn("cosign verify-attestation --type cyclonedx", body)
        self.assertIn("gh attestation verify", body)
        self.assertIn("SHA256SUMS.sigstore.json", body)
        self.assertIn("rustfs-1.2.3.provenance.json.sigstore.json", body)
        self.assertIn("rustfs-1.2.3.sbom.cdx.json.sigstore.json", body)


class CompleteSealSigningTests(unittest.TestCase):
    def test_complete_seal_includes_verified_asset_bundles_before_manifest(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            sealed = root / "sealed"
            sealed.mkdir()
            fake = FakeCosign(root)
            value = inputs()
            lock_bytes = b'version = 4\n[[package]]\nname = "fixture"\nversion = "1.2.3"\n'
            value["lock_sha256"] = hashlib.sha256(lock_bytes).hexdigest()
            c.write_json(sealed / "inputs.json", value)
            c.write_json(sealed / "linux-manifest.json", {"fixture": True})
            archive = sealed / "rustfs-linux-x86_64-gnu-v1.2.3.zip"
            archive.write_bytes(b"archive")
            origin = {"id": 70, "run_attempt": 1, "head_sha": value["workflow_sha"], "head_branch": "main",
                      "event": "workflow_dispatch", "status": "completed", "conclusion": "success",
                      "path": ".github/workflows/release-candidate.yml", "repository": {"full_name": c.REPOSITORY}}
            current = {"id": 80, "run_attempt": 1, "head_sha": "c" * 40, "head_branch": "main",
                       "event": "workflow_dispatch", "status": "in_progress", "conclusion": None,
                       "path": ".github/workflows/release-complete.yml", "repository": {"full_name": c.REPOSITORY}}
            gh_output = root / "github-output"
            gh_output.write_text("")
            binaries = root / "bin"
            binaries.mkdir()
            (binaries / "python3").symlink_to(sys.executable)
            report = "https://github.com/rustfs/backlog/issues/3491"
            candidate = {"release_profile": "stable"}
            summary = {"state": "pass", "publish_allowed": True}
            env = fake.environment(GITHUB_OUTPUT=str(gh_output),
                                   PATH=str(binaries) + os.pathsep + os.environ.get("PATH", ""))
            with patch.dict(os.environ, env), \
                    patch.object(pipeline, "current_run", return_value=current), \
                    patch.object(pipeline.c, "artifact_list", return_value=[]), \
                    patch.object(pipeline.c, "download_artifact"), \
                    patch.object(pipeline, "load_linux", return_value=(value, origin)), \
                    patch.object(pipeline, "certify", return_value=(candidate, summary)), \
                    patch.object(pipeline, "verify_deliveries"), \
                    patch.object(pipeline, "aliases", return_value={"rustfs-linux-x86_64-gnu-latest.zip": archive.name}), \
                    patch.object(pipeline.c, "git_file", return_value=lock_bytes):
                pipeline.complete_seal(70, "e" * 64, report, sealed)
            manifest = c.read_json(sealed / "release-manifest.json")
            names = {item["name"] for item in manifest["files"]}
            for name in signing.release_asset_names(value["version"]):
                self.assertIn(name, names)
                self.assertIn(f"{name}.sigstore.json", names)
                self.assertTrue((sealed / f"{name}.sigstore.json").is_file())
            self.assertEqual(len(fake.commands("sign-blob")), 3)
            self.assertEqual(len(fake.commands("verify-blob")), 3)
            self.assertIn("manifest_sha256=" + c.file_digest(sealed / "release-manifest.json"), gh_output.read_text())

    def test_complete_seal_does_not_write_manifest_when_signing_fails(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            sealed = root / "sealed"
            sealed.mkdir()
            fake = FakeCosign(root)
            value = inputs()
            lock_bytes = b'version = 4\n[[package]]\nname = "fixture"\nversion = "1.2.3"\n'
            value["lock_sha256"] = hashlib.sha256(lock_bytes).hexdigest()
            c.write_json(sealed / "inputs.json", value)
            c.write_json(sealed / "linux-manifest.json", {"fixture": True})
            archive = sealed / "rustfs-linux-x86_64-gnu-v1.2.3.zip"
            archive.write_bytes(b"archive")
            origin = {"id": 70, "run_attempt": 1, "head_sha": value["workflow_sha"], "head_branch": "main",
                      "event": "workflow_dispatch", "status": "completed", "conclusion": "success",
                      "path": ".github/workflows/release-candidate.yml", "repository": {"full_name": c.REPOSITORY}}
            current = {"id": 80, "run_attempt": 1, "head_sha": "c" * 40, "head_branch": "main",
                       "event": "workflow_dispatch", "status": "in_progress", "conclusion": None,
                       "path": ".github/workflows/release-complete.yml", "repository": {"full_name": c.REPOSITORY}}
            gh_output = root / "github-output"
            gh_output.write_text("")
            binaries = root / "bin"
            binaries.mkdir()
            (binaries / "python3").symlink_to(sys.executable)
            env = fake.environment(FAKE_COSIGN_FAIL_SIGN="1", GITHUB_OUTPUT=str(gh_output),
                                   PATH=str(binaries) + os.pathsep + os.environ.get("PATH", ""))
            with patch.dict(os.environ, env), \
                    patch.object(pipeline, "current_run", return_value=current), \
                    patch.object(pipeline.c, "artifact_list", return_value=[]), \
                    patch.object(pipeline.c, "download_artifact"), \
                    patch.object(pipeline, "load_linux", return_value=(value, origin)), \
                    patch.object(pipeline, "certify", return_value=({"release_profile": "stable"}, {"state": "pass", "publish_allowed": True})), \
                    patch.object(pipeline, "verify_deliveries"), \
                    patch.object(pipeline, "aliases", return_value={"rustfs-linux-x86_64-gnu-latest.zip": archive.name}), \
                    patch.object(pipeline.c, "git_file", return_value=lock_bytes):
                with self.assertRaisesRegex(ValueError, "sign-blob"):
                    pipeline.complete_seal(70, "e" * 64, "https://github.com/rustfs/backlog/issues/3491", sealed)
            self.assertFalse((sealed / "release-manifest.json").exists())


if __name__ == "__main__":
    unittest.main()
