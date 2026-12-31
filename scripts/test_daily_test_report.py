#!/usr/bin/env python3
"""Renderer and workflow contract tests for Jepsen and production DST daily reports."""

from __future__ import annotations

import base64
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

from render_daily_test_report import render_dst_report, render_jepsen_report, top_level_valid


ROOT = Path(__file__).resolve().parents[1]
JEPSEN_WORKFLOW = ROOT / ".github/workflows/nightly-jepsen.yml"
CI_WORKFLOW = ROOT / ".github/workflows/ci.yml"


def _job(text: str, name: str) -> str:
    match = re.search(rf"(?m)^  {re.escape(name)}:\n(.*?)(?=^  [A-Za-z0-9-]+:\n|\Z)", text, re.DOTALL)
    if match is None:
        raise AssertionError(f"missing job {name}")
    return match.group(0)


class JepsenReportTests(unittest.TestCase):
    def test_top_level_valid_ignores_nested_checkers_strings_and_comments(self):
        text = """
{:perf {:latency-graph {:valid? true} :valid? true}
 :note "brace { :valid? true host.example 10.1.2.3"
 ; :valid? true
 :valid? false}
"""
        self.assertEqual(top_level_valid(text), "false")
        self.assertIsNone(top_level_valid("{:perf {:valid? true}}"))

    def test_report_counts_scenarios_and_drops_host_material(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            lanes = root / "expansion-evidence" / "lanes"
            valid = lanes / "1x1-hot-append"
            invalid = lanes / "2x2-cold-append"
            ignored = lanes / "n1.lab.internal"
            valid.mkdir(parents=True)
            invalid.mkdir()
            ignored.mkdir()
            (valid / "results.edn").write_text(
                '{:perf {:valid? true} :note "10.0.0.8 password=hunter2 token=ghp_'
                + "a" * 24 + '" :valid? true}\n',
                encoding="utf-8",
            )
            (invalid / "results.edn").write_text(
                '{:perf {:valid? true} :valid? false :error "db.internal.example"}\n',
                encoding="utf-8",
            )
            (ignored / "results.edn").write_text("{:valid? false}\n", encoding="utf-8")
            (lanes / "1x1-append-comparison.log").write_text(
                "Execution error at example.\n"
                "Hot and cold expansion did not prove the same logical result for the pinned candidate.\n"
                "Full report at:\nhttp://10.9.8.7/report\n",
                encoding="utf-8",
            )
            (lanes / "2x2-append-comparison.log").write_text(
                "Hot and cold expansion proved the same logical result.\n",
                encoding="utf-8",
            )
            report = render_jepsen_report(root)
        self.assertIn("| 1x1-hot-append | PASS | checker valid |", report)
        self.assertIn("| 2x2-cold-append | FAIL | checker invalid |", report)
        self.assertIn("| equivalence 1x1-append | FAIL | hot and cold results differ |", report)
        self.assertIn("| equivalence 2x2-append | PASS | hot and cold results match |", report)
        self.assertNotIn("n1.lab.internal", report)
        self.assertNotIn("10.0.0.8", report)
        self.assertNotIn("10.9.8.7", report)
        self.assertNotIn("hunter2", report)
        self.assertNotIn("db.internal.example", report)
        self.assertNotIn("ghp_", report)
        self.assertRegex(report, r"2 passed, 2 failed")
        self.assertNotRegex(report, r"\b(?:\d{1,3}\.){3}\d{1,3}\b")

    def test_missing_evidence_is_an_incomplete_case_report(self):
        report = render_jepsen_report(Path("/tmp/does-not-exist-jepsen-evidence"))
        self.assertIn("No case execution was recorded.", report)


class DstReportTests(unittest.TestCase):
    def test_junit_lists_dst_cases_and_omits_setup_and_secrets(self):
        junit = """<?xml version="1.0" encoding="UTF-8"?>
<testsuites>
  <testsuite name="@setup-script:ecstore-base-stack">
    <testcase name="ecstore-base-stack" classname="@setup-script:ecstore-base-stack" time="0.004"/>
  </testsuite>
  <testsuite name="rustfs-ecstore::dst_production_ecstore">
    <testcase name="dst_prod_test_pass" classname="rustfs-ecstore::dst_production_ecstore" time="2.5"/>
    <testcase name="dst_prod_test_fail" classname="rustfs-ecstore::dst_production_ecstore" time="1">
      <failure message="mismatch at 10.1.2.3 on db.internal.example password=hunter2">detail</failure>
    </testcase>
    <testcase name="dst_prod_test_skip" classname="rustfs-ecstore::dst_production_ecstore">
      <skipped/>
    </testcase>
  </testsuite>
</testsuites>
"""
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "target" / "nextest" / "ci" / "junit.xml"
            path.parent.mkdir(parents=True)
            path.write_text(junit, encoding="utf-8")
            report = render_dst_report(Path(temp))
        self.assertNotIn("ecstore-base-stack", report)
        self.assertIn("| dst_prod_test_pass | PASS | 2.500s | passed |", report)
        self.assertIn("| dst_prod_test_fail | FAIL | 1.000s | mismatch at [redacted] on [redacted] password=[redacted] |", report)
        self.assertIn("| dst_prod_test_skip | SKIPPED | - | skipped |", report)
        self.assertNotIn("10.1.2.3", report)
        self.assertNotIn("hunter2", report)
        self.assertNotIn("db.internal.example", report)
        self.assertLess(
            report.index("dst_prod_test_fail"),
            report.index("dst_prod_test_pass"),
        )

    def test_missing_junit_records_no_cases(self):
        report = render_dst_report(Path("/tmp/does-not-exist-dst-evidence"))
        self.assertIn("No case execution was recorded.", report)


class WorkflowContractTests(unittest.TestCase):
    def test_publisher_rerun_downloads_the_producer_attempt(self):
        for path, prefix in [(CI_WORKFLOW, "production"), (ROOT / ".github/workflows/release-test-reports.yml", "release")]:
            with self.subTest(workflow=path.name):
                text = path.read_text(encoding="utf-8")
                producer = _job(text, "production-dst")
                publisher = _job(text, "publish-production-dst-report" if prefix == "production" else "publish-dst-report")
                self.assertIn("evidence_attempt: ${{ github.run_attempt }}", producer)
                names = re.findall(r"name: (\S+-dst-evidence-.+)", producer + publisher)
                self.assertEqual(len(names), 2)
                upload = names[0].replace("${{ github.run_attempt }}", "1")
                download = names[1].replace("${{ needs.production-dst.outputs.evidence_attempt }}", "1").replace("${{ github.run_attempt }}", "2")
                self.assertEqual(download, upload)

    def test_nightly_updates_keep_same_day_release_sections(self):
        for path, job in [(CI_WORKFLOW, "publish-production-dst-report"), (JEPSEN_WORKFLOW, "publish-jepsen-report")]:
            self.assertIn("scripts/test_report_delivery.py daily-payload", _job(path.read_text(encoding="utf-8"), job))
        sections = "".join(
            f"<!-- daily-report-section suite=default run={run} attempt=1 -->\nrelease {run}\n<!-- /daily-report-section -->\n"
            for run in (23, 42)
        )
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("new nightly\n", encoding="utf-8")
            cmd = [sys.executable, str(ROOT / "scripts/test_report_delivery.py"), "daily-payload",
                   "--report-file", str(report), "--message", "report"]
            for previous in ("", "old nightly\n", "# Reports\n\n" + sections, "old nightly\n\n" + sections):
                with self.subTest(previous=previous[:15]):
                    old = {"sha": "previous", "encoding": "base64", "content": base64.b64encode(previous.encode()).decode()} if previous else None
                    result = subprocess.run(cmd, input=json.dumps(old), text=True, check=True, capture_output=True)
                    payload = json.loads(result.stdout)
                    self.assertEqual(payload.get("sha"), "previous" if previous else None)
                    self.assertEqual(base64.b64decode(payload["content"]).decode(), "new nightly\n" + ("\n" + sections if sections in previous else ""))
            invalid = subprocess.run(cmd, input='{"sha":"previous","encoding":"none","content":""}', text=True, capture_output=True)
            self.assertNotEqual(invalid.returncode, 0)
            self.assertEqual(invalid.stdout, "")

    def test_jepsen_publish_is_non_blocking_and_leaves_the_alert_alone(self):
        text = JEPSEN_WORKFLOW.read_text(encoding="utf-8")
        publish = _job(text, "publish-jepsen-report")
        alert = _job(text, "alert-on-failure")
        self.assertIn("name: Publish daily Jepsen report", publish)
        self.assertIn("always()", publish)
        self.assertIn("continue-on-error: true", publish)
        self.assertIn("reports/jespen/", publish)
        self.assertIn("scripts/test_report_delivery.py email", publish)
        self.assertIn("vars.TEST_REPORT_EMAIL_RECIPIENTS", publish)
        self.assertNotIn("publish_daily_report.py", publish)
        self.assertNotIn("BACKLOG_ISSUE_TOKEN", publish)
        self.assertIn("needs: [resolve-candidate, jepsen-expansion-gate]", alert)
        self.assertIn("secrets.BACKLOG_ISSUE_TOKEN", alert)
        self.assertNotIn("publish-jepsen-report", alert)
        self.assertNotIn("jespen", alert)

    def test_dst_publish_runs_only_on_main_and_does_not_gate_ci(self):
        text = CI_WORKFLOW.read_text(encoding="utf-8")
        dst = _job(text, "production-dst")
        publish = _job(text, "publish-production-dst-report")
        required = _job(text, "required-checks")
        alert = _job(text, "alert-on-failure")
        self.assertNotIn("publish_daily_report.py", dst)
        self.assertNotIn("continue-on-error:", dst)
        self.assertIn("name: Publish production DST daily report", publish)
        self.assertIn("needs: [production-dst]", publish)
        self.assertIn("always()", publish)
        self.assertIn("needs.production-dst.result != 'skipped'", publish)
        self.assertIn("github.ref == 'refs/heads/main'", publish)
        self.assertIn("github.event_name == 'push'", publish)
        self.assertIn("github.event_name == 'schedule'", publish)
        self.assertIn("github.event_name == 'workflow_dispatch'", publish)
        self.assertNotIn("pull_request", publish)
        self.assertNotIn("merge_group", publish)
        self.assertIn("continue-on-error: true", publish)
        self.assertIn("reports/dst/", publish)
        self.assertIn("scripts/test_report_delivery.py email", publish)
        self.assertNotIn("publish_daily_report.py", publish)
        self.assertNotIn("publish-production-dst-report", required)
        self.assertNotIn("publish-production-dst-report", alert)

    def test_formal_release_workflow_publishes_dst_and_jepsen_reports(self):
        text = (ROOT / ".github/workflows/release-test-reports.yml").read_text(encoding="utf-8")
        publish = (ROOT / ".github/workflows/release-publish.yml").read_text(encoding="utf-8")
        self.assertIn("workflow_call:", text)
        self.assertIn("workflow_dispatch:", text)
        self.assertNotIn("types: [published]", text)
        self.assertIn("uses: ./.github/workflows/release-test-reports.yml", publish)
        self.assertIn("needs: [verify, version]", publish)
        self.assertIn("scripts/test_report_delivery.py classify", text)
        self.assertIn("scripts/test_report_delivery.py seal", text)
        self.assertIn("manifest_sha256: ${{ inputs.manifest_sha256 }}", publish)
        self.assertIn("source_sha: ${{ needs.verify.outputs.source_sha }}", publish)
        self.assertIn("tagged source checkout, not the installed Debian package", text)
        self.assertIn("receiver run", text)
        self.assertIn("release-manifest.json", text)
        self.assertIn("--category dst", text)
        self.assertIn("--category jespen", text)
        self.assertIn("REPORT_RELEASE_VERSION", text)
        self.assertIn("REPORT_PACKAGE_URL", text)
        self.assertIn("REPORT_PACKAGE_SHA256", text)
        self.assertIn("formal-release-ready", text)
        self.assertIn('["event_type","package_sha256","package_url","source_repo","source_sha","version"]', text)
        self.assertNotIn("tag: $tag", text)
        self.assertIn("HTTP 204 is not proof that a suite ran", text)
        self.assertIn("rustfs/performance", text)
        self.assertNotIn("1.1.0-preview", text)


if __name__ == "__main__":
    unittest.main()
