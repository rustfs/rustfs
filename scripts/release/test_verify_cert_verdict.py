#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for fail-closed external release certification verdict verification."""

from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import verify_cert_verdict as vcv

UTC = timezone.utc
NOW = datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC)
VERSION = "1.2.3"
SOURCE_SHA = "a" * 40
PACKAGE_SHA = "b" * 64


def make_verdict(
    *,
    gates_to_pass=vcv.ALL_GATES,
    generated_at: str | None = None,
    gate_generated_at: str | None = None,
    version: str = VERSION,
    source_sha: str = SOURCE_SHA,
    package_sha256: str = PACKAGE_SHA,
    profile: str = "rc-full",
    provenance_status: str = "VERIFIED",
) -> dict:
    gen = generated_at if generated_at is not None else (NOW - timedelta(hours=1)).isoformat()
    gate_gen = gate_generated_at if gate_generated_at is not None else (NOW - timedelta(hours=2)).isoformat()
    pass_set = set(gates_to_pass)
    gates = {}
    for idx, gid in enumerate(vcv.ALL_GATES, start=1):
        if gid in pass_set:
            gates[gid] = {
                "gate_id": gid,
                "number": str(idx),
                "title": f"Gate {idx}",
                "required": True,
                "status": "PASS",
                "passed": True,
                "adapter": "schema-v1",
                "suite": gid,
                "source_path": f"evidence/{gid}.json",
                "generated_at_utc": gate_gen,
                "age_hours": 2.0,
                "provenance_status": provenance_status,
                "recorded_candidate": {
                    "version": version,
                    "source_sha": source_sha,
                    "package_sha256": package_sha256,
                },
                "detail": "ok",
                "failure_reasons": [],
            }
        else:
            gates[gid] = {
                "gate_id": gid,
                "number": str(idx),
                "title": f"Gate {idx}",
                "required": False,
                "status": "NOT_REQUIRED",
                "passed": True,
                "adapter": None,
                "source_path": None,
                "generated_at_utc": None,
                "age_hours": None,
                "provenance_status": "NONE",
                "recorded_candidate": None,
                "detail": "no evidence verdict supplied",
                "failure_reasons": [],
            }
    return {
        "schema_version": 1,
        "status": "PASS",
        "verdict": "PASS",
        "overall_passed": True,
        "generated_at_utc": gen,
        "profile": profile,
        "max_age_hours": 168.0,
        "require_provenance": True,
        "candidate": {
            "version": version,
            "source_sha": source_sha,
            "package_sha256": package_sha256,
        },
        "required_gates": list(gates_to_pass),
        "summary": {
            "total_gates": len(vcv.ALL_GATES),
            "required_total": len(gates_to_pass),
            "required_passed": len(gates_to_pass),
            "required_failed": 0,
            "required_missing": 0,
            "failure_count": 0,
        },
        "gates": gates,
        "failure_reasons": [],
    }


def write_json(path: Path, data: object) -> str:
    raw = (json.dumps(data, indent=2, sort_keys=True) + "\n").encode("utf-8")
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


class VerifyCertVerdictTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.inputs_path = self.root / "inputs.json"
        self.linux_manifest_path = self.root / "linux-manifest.json"
        write_json(
            self.inputs_path,
            {
                "schema": 1,
                "version": VERSION,
                "source_sha": SOURCE_SHA,
            },
        )
        write_json(
            self.linux_manifest_path,
            {
                "schema": 1,
                "stage": "linux",
                "summary": {
                    "version": VERSION,
                    "product_commit": SOURCE_SHA,
                },
                "files": [
                    {"name": "inputs.json", "sha256": "1" * 64, "size": 100},
                    {"name": f"rustfs-linux-x86_64-gnu-v{VERSION}.zip", "sha256": PACKAGE_SHA, "size": 1024},
                    {"name": f"rustfs-linux-x86_64-musl-v{VERSION}.zip", "sha256": "c" * 64, "size": 1024},
                ],
            },
        )

    def _write_verdict(self, doc: object, name: str = "release-cert-verdict.json") -> tuple[Path, str]:
        path = self.root / name
        digest = write_json(path, doc)
        return path, digest

    def _codes(self, receipt: dict) -> set[str]:
        return {item["code"] for item in receipt["findings"]}

    def test_valid_rc_full_pass_with_inputs_linux_manifest_and_sha256(self):
        path, digest = self._write_verdict(make_verdict())
        receipt = vcv.verify_verdict(
            path,
            expected_sha256=digest,
            profile="rc-full",
            inputs_path=self.inputs_path,
            linux_manifest_path=self.linux_manifest_path,
            now_utc=NOW,
        )
        self.assertTrue(receipt["verified"], receipt["findings"])
        self.assertEqual(receipt["status"], "PASS")
        self.assertEqual(receipt["verdict_sha256"], digest)
        self.assertEqual(len(receipt["required_gates"]), 10)
        self.assertEqual(receipt["findings"], [])
        self.assertTrue(receipt["require_provenance"])

    def test_profiles_spot_cert_nightly_and_custom_require_gate(self):
        spot_gates = ("gate_2_crash_fault", "gate_4_protocol_ecosystem", "gate_6_soak_72h")
        path, _ = self._write_verdict(make_verdict(gates_to_pass=spot_gates, profile="spot-cert"), "spot-cert.json")
        spot_receipt = vcv.verify_verdict(
            path,
            profile="spot-cert",
            inputs_path=self.inputs_path,
            linux_manifest_path=self.linux_manifest_path,
            now_utc=NOW,
        )
        self.assertTrue(spot_receipt["verified"], spot_receipt["findings"])
        self.assertEqual(spot_receipt["required_gates"], list(spot_gates))

        # rc-full must reject spot-cert verdict because the other 7 gates are not PASS.
        rc_receipt = vcv.verify_verdict(
            path,
            profile="rc-full",
            inputs_path=self.inputs_path,
            linux_manifest_path=self.linux_manifest_path,
            now_utc=NOW,
        )
        self.assertFalse(rc_receipt["verified"])
        self.assertIn("GATE_NOT_PASS", self._codes(rc_receipt))

        nightly_gates = (
            "gate_1_dst",
            "gate_2_crash_fault",
            "gate_4_protocol_ecosystem",
            "gate_8_security_worm",
        )
        n_path, _ = self._write_verdict(make_verdict(gates_to_pass=nightly_gates, profile="nightly"), "nightly.json")
        n_receipt = vcv.verify_verdict(
            n_path,
            profile="nightly",
            version=VERSION,
            source_sha=SOURCE_SHA,
            package_sha256=PACKAGE_SHA,
            now_utc=NOW,
        )
        self.assertTrue(n_receipt["verified"], n_receipt["findings"])

        custom_receipt = vcv.verify_verdict(
            path,
            profile="custom",
            require_gates=["crash,soak"],
            version=VERSION,
            source_sha=SOURCE_SHA,
            package_sha256=PACKAGE_SHA,
            now_utc=NOW,
        )
        self.assertTrue(custom_receipt["verified"], custom_receipt["findings"])
        self.assertEqual(custom_receipt["required_gates"], ["gate_2_crash_fault", "gate_6_soak_72h"])

    def test_candidate_manifest_and_deliverables_formats_and_conflict(self):
        path, _ = self._write_verdict(make_verdict())
        flat_manifest = self.root / "candidate-manifest.json"
        write_json(
            flat_manifest,
            {"version": VERSION, "source_sha": SOURCE_SHA, "package_sha256": PACKAGE_SHA},
        )
        r1 = vcv.verify_verdict(path, candidate_manifest_path=flat_manifest, now_utc=NOW)
        self.assertTrue(r1["verified"], r1["findings"])

        assembled_manifest = self.root / "candidate.json"
        write_json(
            assembled_manifest,
            {
                "schema_version": 1,
                "version": VERSION,
                "product_commit": SOURCE_SHA,
                "deliverables": [
                    {"name": f"rustfs-linux-x86_64-gnu-v{VERSION}.zip", "sha256": PACKAGE_SHA},
                ],
            },
        )
        r2 = vcv.verify_verdict(path, candidate_manifest_path=assembled_manifest, now_utc=NOW)
        self.assertTrue(r2["verified"], r2["findings"])

        # Conflicting CLI override vs inputs.json must fail closed.
        r_conflict = vcv.verify_verdict(
            path,
            inputs_path=self.inputs_path,
            source_sha="f" * 40,
            now_utc=NOW,
        )
        self.assertFalse(r_conflict["verified"])
        self.assertIn("CANDIDATE_CONFLICT", self._codes(r_conflict))

    def test_digest_pin_mismatch_and_invalid_pin_rejected(self):
        path, _ = self._write_verdict(make_verdict())
        mismatch = vcv.verify_verdict(path, expected_sha256="0" * 64, now_utc=NOW)
        self.assertFalse(mismatch["verified"])
        self.assertIn("VERDICT_DIGEST_MISMATCH", self._codes(mismatch))

        invalid_pin = vcv.verify_verdict(path, expected_sha256="not-a-sha256", now_utc=NOW)
        self.assertFalse(invalid_pin["verified"])
        self.assertIn("VERDICT_DIGEST_MISMATCH", self._codes(invalid_pin))

    def test_provenance_mismatches_rejected(self):
        # source_sha mismatch
        p_sha, _ = self._write_verdict(make_verdict(source_sha="e" * 40), "bad-sha.json")
        r_sha = vcv.verify_verdict(
            p_sha, inputs_path=self.inputs_path, linux_manifest_path=self.linux_manifest_path, now_utc=NOW
        )
        self.assertFalse(r_sha["verified"])
        self.assertIn("PROVENANCE_MISMATCH", self._codes(r_sha))

        # package_sha256 mismatch
        p_pkg, _ = self._write_verdict(make_verdict(package_sha256="d" * 64), "bad-pkg.json")
        r_pkg = vcv.verify_verdict(
            p_pkg, inputs_path=self.inputs_path, linux_manifest_path=self.linux_manifest_path, now_utc=NOW
        )
        self.assertFalse(r_pkg["verified"])
        self.assertIn("PROVENANCE_MISMATCH", self._codes(r_pkg))

        # version mismatch
        p_ver, _ = self._write_verdict(make_verdict(version="1.2.4"), "bad-ver.json")
        r_ver = vcv.verify_verdict(
            p_ver, inputs_path=self.inputs_path, linux_manifest_path=self.linux_manifest_path, now_utc=NOW
        )
        self.assertFalse(r_ver["verified"])
        self.assertIn("PROVENANCE_MISMATCH", self._codes(r_ver))

        # Per-gate recorded_candidate mismatch even if top-level candidate matches
        doc = make_verdict()
        doc["gates"]["gate_3_jepsen"]["recorded_candidate"]["source_sha"] = "9" * 40
        p_gate, _ = self._write_verdict(doc, "bad-gate-sha.json")
        r_gate = vcv.verify_verdict(p_gate, require_provenance=True, now_utc=NOW)
        self.assertFalse(r_gate["verified"])
        self.assertIn("PROVENANCE_MISMATCH", self._codes(r_gate))

    def test_provenance_status_not_verified_rejected(self):
        for bad_status, expected_code in (
            ("UNATTESTED", "PROVENANCE_MISSING"),
            ("PARTIAL", "PROVENANCE_MISSING"),
            ("UNPINNED", "PROVENANCE_MISSING"),
            ("MISMATCH", "PROVENANCE_MISMATCH"),
            ("CONFLICT", "PROVENANCE_MISMATCH"),
        ):
            with self.subTest(provenance_status=bad_status):
                doc = make_verdict()
                doc["gates"]["gate_1_dst"]["provenance_status"] = bad_status
                path, _ = self._write_verdict(doc, f"prov-{bad_status}.json")
                receipt = vcv.verify_verdict(
                    path,
                    inputs_path=self.inputs_path,
                    linux_manifest_path=self.linux_manifest_path,
                    now_utc=NOW,
                )
                self.assertFalse(receipt["verified"])
                self.assertIn(expected_code, self._codes(receipt))

    def test_stale_future_naive_and_non_utc_timestamps_rejected(self):
        # Top-level stale (> 168h)
        stale_ts = (NOW - timedelta(hours=169)).isoformat()
        p_stale, _ = self._write_verdict(make_verdict(generated_at=stale_ts), "stale.json")
        r_stale = vcv.verify_verdict(p_stale, now_utc=NOW)
        self.assertFalse(r_stale["verified"])
        self.assertIn("STALE_VERDICT", self._codes(r_stale))

        # Fresh top-level, but stale gate timestamp (anti-reaggregation)
        p_gate_stale, _ = self._write_verdict(make_verdict(gate_generated_at=stale_ts), "gate-stale.json")
        r_gate_stale = vcv.verify_verdict(p_gate_stale, now_utc=NOW)
        self.assertFalse(r_gate_stale["verified"])
        self.assertIn("STALE_VERDICT", self._codes(r_gate_stale))

        # Future skew > 15 min fails; <= 15 min passes
        future_ok = (NOW + timedelta(minutes=10)).isoformat()
        p_fok, _ = self._write_verdict(make_verdict(generated_at=future_ok), "future-ok.json")
        self.assertTrue(vcv.verify_verdict(p_fok, now_utc=NOW)["verified"])

        future_bad = (NOW + timedelta(minutes=16)).isoformat()
        p_fbad, _ = self._write_verdict(make_verdict(generated_at=future_bad), "future-bad.json")
        r_fbad = vcv.verify_verdict(p_fbad, now_utc=NOW)
        self.assertFalse(r_fbad["verified"])
        self.assertIn("FUTURE_TIMESTAMP", self._codes(r_fbad))

        # Naive, non-UTC offset, whitespace-padded, date-only timestamps all fail
        for bad_ts in (
            "2026-12-09T11:00:00",
            "2026-12-09T19:00:00+08:00",
            "2026-12-09T06:00:00-05:00",
            "2026-12-09T11:00:00Z\n",
            "2026-12-09",
            "not-a-timestamp",
            "",
        ):
            with self.subTest(bad_ts=bad_ts):
                p_bad, _ = self._write_verdict(make_verdict(generated_at=bad_ts), "bad-ts.json")
                r_bad = vcv.verify_verdict(p_bad, now_utc=NOW)
                self.assertFalse(r_bad["verified"])
                self.assertIn("INVALID_TIMESTAMP", self._codes(r_bad))

        # Z suffix accepted cleanly
        z_ts = (NOW - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        p_z, _ = self._write_verdict(make_verdict(generated_at=z_ts, gate_generated_at=z_ts), "z-ts.json")
        self.assertTrue(vcv.verify_verdict(p_z, now_utc=NOW)["verified"])

    def test_dry_run_and_non_pass_statuses_rejected(self):
        cases = [
            ("top_status_dry_run", lambda d: d.update(status="DRY_RUN"), "DRY_RUN_NOT_CERTIFIED"),
            ("top_dry_run_flag", lambda d: d.update(dry_run=True), "DRY_RUN_NOT_CERTIFIED"),
            ("top_mode_dry_run", lambda d: d.update(mode="dry-run"), "DRY_RUN_NOT_CERTIFIED"),
            ("gate_dry_run_flag", lambda d: d["gates"]["gate_2_crash_fault"].update(dry_run=True), "DRY_RUN_NOT_CERTIFIED"),
            ("gate_status_dry_run", lambda d: d["gates"]["gate_2_crash_fault"].update(status="DRY_RUN"), "DRY_RUN_NOT_CERTIFIED"),
            ("top_status_fail", lambda d: d.update(status="FAIL"), "VERDICT_STATUS_NOT_PASS"),
            ("top_status_inconclusive", lambda d: d.update(status="INCONCLUSIVE"), "VERDICT_STATUS_NOT_PASS"),
            ("top_overall_passed_false", lambda d: d.update(overall_passed=False), "VERDICT_STATUS_NOT_PASS"),
            ("top_failure_reasons", lambda d: d.update(failure_reasons=["boom"]), "VERDICT_HAS_FAILURES"),
            ("summary_failure_count", lambda d: d["summary"].update(failure_count=1), "VERDICT_HAS_FAILURES"),
        ]
        for label, mutate, expected_code in cases:
            with self.subTest(case=label):
                doc = make_verdict()
                mutate(doc)
                path, _ = self._write_verdict(doc, f"{label}.json")
                receipt = vcv.verify_verdict(path, now_utc=NOW)
                self.assertFalse(receipt["verified"])
                self.assertIn(expected_code, self._codes(receipt))

    def test_missing_failing_and_non_bool_gates_rejected(self):
        # Missing required gate
        doc_missing = make_verdict()
        del doc_missing["gates"]["gate_10_supply_chain"]
        p_missing, _ = self._write_verdict(doc_missing, "missing-gate.json")
        r_missing = vcv.verify_verdict(p_missing, now_utc=NOW)
        self.assertFalse(r_missing["verified"])
        self.assertIn("MISSING_REQUIRED_GATE", self._codes(r_missing))

        # Failing required gate
        doc_fail = make_verdict()
        doc_fail["gates"]["gate_4_protocol_ecosystem"]["status"] = "FAIL"
        doc_fail["gates"]["gate_4_protocol_ecosystem"]["passed"] = False
        p_fail, _ = self._write_verdict(doc_fail, "fail-gate.json")
        r_fail = vcv.verify_verdict(p_fail, now_utc=NOW)
        self.assertFalse(r_fail["verified"])
        self.assertIn("GATE_NOT_PASS", self._codes(r_fail))

        # Gate with PASS status but non-empty failure_reasons
        doc_reasons = make_verdict()
        doc_reasons["gates"]["gate_6_soak_72h"]["failure_reasons"] = ["rss drift"]
        p_reasons, _ = self._write_verdict(doc_reasons, "gate-reasons.json")
        r_reasons = vcv.verify_verdict(p_reasons, now_utc=NOW)
        self.assertFalse(r_reasons["verified"])
        self.assertIn("GATE_HAS_FAILURES", self._codes(r_reasons))

        # Gate with passed=1 (int, not bool!)
        doc_int = make_verdict()
        doc_int["gates"]["gate_1_dst"]["passed"] = 1
        p_int, _ = self._write_verdict(doc_int, "gate-int-passed.json")
        r_int = vcv.verify_verdict(p_int, now_utc=NOW)
        self.assertFalse(r_int["verified"])
        self.assertIn("MALFORMED_GATE", self._codes(r_int))

        # Non-required gate recording FAIL status, non-empty failure_reasons, or non-dict must also fail closed
        spot_gates = ("gate_2_crash_fault", "gate_4_protocol_ecosystem", "gate_6_soak_72h")
        doc_extra_fail = make_verdict(gates_to_pass=spot_gates, profile="spot-cert")
        doc_extra_fail["gates"]["gate_9_perf_baseline"]["status"] = "FAIL"
        p_extra, _ = self._write_verdict(doc_extra_fail, "extra-fail.json")
        r_extra = vcv.verify_verdict(p_extra, profile="spot-cert", now_utc=NOW)
        self.assertFalse(r_extra["verified"])
        self.assertIn("GATE_NOT_PASS", self._codes(r_extra))

        doc_extra_reason = make_verdict(gates_to_pass=spot_gates, profile="spot-cert")
        doc_extra_reason["gates"]["gate_9_perf_baseline"]["failure_reasons"] = ["hidden error"]
        p_extra_r, _ = self._write_verdict(doc_extra_reason, "extra-reason.json")
        r_extra_r = vcv.verify_verdict(p_extra_r, profile="spot-cert", now_utc=NOW)
        self.assertFalse(r_extra_r["verified"])
        self.assertIn("GATE_HAS_FAILURES", self._codes(r_extra_r))

        doc_extra_bad = make_verdict(gates_to_pass=spot_gates, profile="spot-cert")
        doc_extra_bad["gates"]["gate_9_perf_baseline"] = "corrupt"
        p_extra_b, _ = self._write_verdict(doc_extra_bad, "extra-bad.json")
        r_extra_b = vcv.verify_verdict(p_extra_b, profile="spot-cert", now_utc=NOW)
        self.assertFalse(r_extra_b["verified"])
        self.assertIn("MALFORMED_VERDICT", self._codes(r_extra_b))

    def test_corrupt_non_object_duplicate_keys_bool_schema_and_symlink_rejected(self):
        # Corrupt JSON
        p_corrupt = self.root / "corrupt.json"
        p_corrupt.write_text("{not valid json", encoding="utf-8")
        r_corrupt = vcv.verify_verdict(p_corrupt, now_utc=NOW)
        self.assertFalse(r_corrupt["verified"])
        self.assertIn("MALFORMED_VERDICT", self._codes(r_corrupt))

        # Non-object JSON
        for idx, raw in enumerate(("[]", '"PASS"', "42", "null", "true")):
            p_nonobj = self.root / f"nonobj-{idx}.json"
            p_nonobj.write_text(raw, encoding="utf-8")
            r_nonobj = vcv.verify_verdict(p_nonobj, now_utc=NOW)
            self.assertFalse(r_nonobj["verified"])
            self.assertIn("MALFORMED_VERDICT", self._codes(r_nonobj))

        # Duplicate JSON keys
        p_dup = self.root / "dup.json"
        p_dup.write_text('{"schema_version": 1, "status": "FAIL", "status": "PASS"}', encoding="utf-8")
        r_dup = vcv.verify_verdict(p_dup, now_utc=NOW)
        self.assertFalse(r_dup["verified"])
        self.assertIn("MALFORMED_VERDICT", self._codes(r_dup))

        # schema_version: true (Python True == 1 trap!)
        for bad_schema in (True, False, 2, 0, "1", None):
            with self.subTest(schema_version=bad_schema):
                doc = make_verdict()
                doc["schema_version"] = bad_schema
                p_schema, _ = self._write_verdict(doc, "bad-schema.json")
                r_schema = vcv.verify_verdict(p_schema, now_utc=NOW)
                self.assertFalse(r_schema["verified"])
                self.assertIn("MALFORMED_VERDICT", self._codes(r_schema))

        # Symlink verdict file rejected
        target_path, _ = self._write_verdict(make_verdict(), "real.json")
        link_path = self.root / "link.json"
        link_path.symlink_to(target_path)
        r_link = vcv.verify_verdict(link_path, now_utc=NOW)
        self.assertFalse(r_link["verified"])
        self.assertIn("VERDICT_MISSING", self._codes(r_link))

        # Symlink receipt destination rejected
        receipt_target = self.root / "real-receipt.json"
        receipt_target.write_text("do not overwrite\n", encoding="utf-8")
        receipt_link = self.root / "receipt-link.json"
        receipt_link.symlink_to(receipt_target)
        with self.assertRaises(ValueError):
            vcv.write_receipt(receipt_link, {"verified": True})
        self.assertEqual(receipt_target.read_text(encoding="utf-8"), "do not overwrite\n")

    def test_cli_entry_point_pass_and_fail_emit_receipt(self):
        fresh = datetime.now(UTC).isoformat()
        path, digest = self._write_verdict(make_verdict(generated_at=fresh, gate_generated_at=fresh), "cli-pass.json")
        receipt_pass = self.root / "receipt-pass.json"
        cmd = [
            sys.executable,
            str(Path(vcv.__file__)),
            "--verdict",
            str(path),
            "--sha256",
            digest,
            "--inputs",
            str(self.inputs_path),
            "--linux-manifest",
            str(self.linux_manifest_path),
            "--profile",
            "rc-full",
            "--receipt",
            str(receipt_pass),
        ]
        good = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
        self.assertEqual(good.returncode, 0, good.stderr)
        parsed_pass = json.loads(receipt_pass.read_text(encoding="utf-8"))
        self.assertTrue(parsed_pass["verified"])
        self.assertEqual(parsed_pass["status"], "PASS")

        receipt_fail = self.root / "receipt-fail.json"
        bad_cmd = copy.deepcopy(cmd)
        bad_cmd[bad_cmd.index("--sha256") + 1] = "0" * 64
        bad_cmd[bad_cmd.index("--receipt") + 1] = str(receipt_fail)
        bad = subprocess.run(bad_cmd, capture_output=True, text=True, timeout=15)
        self.assertEqual(bad.returncode, 1)
        self.assertIn("VERDICT_DIGEST_MISMATCH", bad.stderr)
        parsed_fail = json.loads(receipt_fail.read_text(encoding="utf-8"))
        self.assertFalse(parsed_fail["verified"])
        self.assertEqual(parsed_fail["status"], "FAIL")


if __name__ == "__main__":
    unittest.main()
