#!/usr/bin/env python3
"""Contract tests for .github/workflows/nightly-jepsen.yml and candidate resolution."""

from __future__ import annotations

from pathlib import Path
import re
import unittest

from resolve_nightly_jepsen_candidate import resolve_inputs
from validation_registry import monitored_workflows, workflow_entry

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github/workflows/nightly-jepsen.yml"


class NightlyJepsenWorkflowTests(unittest.TestCase):
    def test_workflow_pins_jepsen_commit_and_triggers_after_nightly_gnu_build(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        self.assertIn('workflows: ["Nightly GNU Build"]', text)
        self.assertIn("types: [completed]", text)
        self.assertIn("workflow_dispatch:", text)
        uses_match = re.search(
            r"uses:\s+rustfs/Jepsen/\.github/workflows/expansion-gate\.yml@([0-9a-f]{40})\b",
            text,
        )
        self.assertIsNotNone(uses_match, "Jepsen reusable workflow must be pinned to a 40-char commit SHA")
        ref_match = re.search(r"jepsen_ref:\s+([0-9a-f]{40})\b", text)
        self.assertIsNotNone(ref_match, "jepsen_ref input must be pinned to a 40-char commit SHA")
        self.assertEqual(uses_match.group(1), ref_match.group(1))
        self.assertIn("./.github/actions/schedule-failure-issue", text)

    def test_watchdog_monitors_the_upstream_build_and_child_owns_failure_alerts(self):
        entry = workflow_entry(".github/workflows/nightly-jepsen.yml")
        monitored = {item["name"] for item in monitored_workflows()}
        self.assertNotIn(entry["name"], monitored)
        self.assertIn("Nightly GNU Build", monitored)
        self.assertEqual(entry["failure_owner"], "workflow")

    def test_resolve_inputs_workflow_run_uses_scheduled_nightly_build(self):
        called = []

        def fake_resolver(run_id, attempt):
            called.append((run_id, attempt))
            return {
                "manifest": {
                    "package_url": f"https://dl.rustfs.com/artifacts/rustfs/packages/nightly/runs/{run_id}/{attempt}/{'a' * 64}/rustfs.deb",
                    "package_sha256": "a" * 64,
                    "source_sha": "b" * 40,
                }
            }

        out = resolve_inputs(
            {"GITHUB_EVENT_NAME": "workflow_run", "GITHUB_EVENT_PATH": "/unused"},
            event_loader=lambda _: {
                "workflow_run": {
                    "id": 98765,
                    "run_attempt": 2,
                    "event": "schedule",
                    "conclusion": "success",
                }
            },
            run_resolver=fake_resolver,
        )
        self.assertEqual(called, [(98765, 2)])
        self.assertEqual(out["candidate_kind"], "deb")
        self.assertEqual(out["candidate_sha256"], "a" * 64)
        self.assertEqual(out["source_sha"], "b" * 40)

    def test_resolve_inputs_rejects_unscheduled_or_failed_workflow_run(self):
        with self.assertRaisesRegex(ValueError, "scheduled"):
            resolve_inputs(
                {"GITHUB_EVENT_NAME": "workflow_run", "GITHUB_EVENT_PATH": "/unused"},
                event_loader=lambda _: {
                    "workflow_run": {
                        "id": 1,
                        "run_attempt": 1,
                        "event": "workflow_dispatch",
                        "conclusion": "success",
                    }
                },
            )
        with self.assertRaisesRegex(ValueError, "did not succeed"):
            resolve_inputs(
                {"GITHUB_EVENT_NAME": "workflow_run", "GITHUB_EVENT_PATH": "/unused"},
                event_loader=lambda _: {
                    "workflow_run": {
                        "id": 1,
                        "run_attempt": 1,
                        "event": "schedule",
                        "conclusion": "failure",
                    }
                },
            )

    def test_resolve_inputs_workflow_dispatch_direct_candidate_url(self):
        out = resolve_inputs(
            {
                "GITHUB_EVENT_NAME": "workflow_dispatch",
                "INPUT_CANDIDATE_URL": "https://dl.rustfs.com/artifacts/rustfs/packages/nightly/rustfs-nightly-latest.deb",
                "INPUT_CANDIDATE_SHA256": "c" * 64,
                "INPUT_CANDIDATE_KIND": "deb",
            }
        )
        self.assertEqual(out["candidate_kind"], "deb")
        self.assertEqual(out["candidate_sha256"], "c" * 64)

        with self.assertRaisesRegex(ValueError, "https://"):
            resolve_inputs(
                {
                    "GITHUB_EVENT_NAME": "workflow_dispatch",
                    "INPUT_CANDIDATE_URL": "http://insecure.example/rustfs.deb",
                    "INPUT_CANDIDATE_SHA256": "c" * 64,
                    "INPUT_CANDIDATE_KIND": "deb",
                }
            )

        with self.assertRaisesRegex(ValueError, "SHA-256"):
            resolve_inputs(
                {
                    "GITHUB_EVENT_NAME": "workflow_dispatch",
                    "INPUT_CANDIDATE_URL": "https://dl.rustfs.com/rustfs.deb",
                    "INPUT_CANDIDATE_SHA256": "not-a-sha",
                    "INPUT_CANDIDATE_KIND": "deb",
                }
            )

    def test_direct_candidate_url_rejects_invalid_host_and_unsafe_characters(self):
        for url in (
            "https:///rustfs.deb",
            "https://example.org /rustfs.deb",
            "https://example.org/rustfs.deb" + chr(10),
            "https://example.org/rustfs.deb" + chr(127),
            "https://user@example.org/rustfs.deb",
        ):
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, "candidate_url"):
                resolve_inputs(
                    {
                        "GITHUB_EVENT_NAME": "workflow_dispatch",
                        "INPUT_CANDIDATE_URL": url,
                        "INPUT_CANDIDATE_SHA256": "c" * 64,
                    }
                )

    def test_resolve_inputs_workflow_dispatch_build_run_id(self):
        called = []

        def fake_resolver(run_id, attempt):
            called.append((run_id, attempt))
            return {
                "manifest": {
                    "package_url": f"https://dl.rustfs.com/artifacts/rustfs/packages/nightly/runs/{run_id}/{attempt}/{'d' * 64}/rustfs.deb",
                    "package_sha256": "d" * 64,
                    "source_sha": "e" * 40,
                }
            }

        out = resolve_inputs(
            {
                "GITHUB_EVENT_NAME": "workflow_dispatch",
                "INPUT_BUILD_RUN_ID": "4242",
                "INPUT_BUILD_RUN_ATTEMPT": "3",
            },
            run_resolver=fake_resolver,
        )
        self.assertEqual(called, [(4242, 3)])
        self.assertEqual(out["candidate_sha256"], "d" * 64)


if __name__ == "__main__":
    unittest.main()
