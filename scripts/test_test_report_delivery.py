#!/usr/bin/env python3
"""Contract tests for formal-release classification and nightly report email."""

from __future__ import annotations

from pathlib import Path
import smtplib
import tempfile
import unittest
from unittest.mock import MagicMock

from test_report_delivery import (
    deliver_email,
    formal_release_version,
    package_identity,
    parse_recipients,
    published_seal_identity,
    receiver_artifact,
    receiver_retry_action,
)


class FormalReleaseTests(unittest.TestCase):
    def test_accepts_only_plain_xyz_releases(self):
        self.assertEqual(formal_release_version("1.0.7"), "1.0.7")
        self.assertEqual(formal_release_version(" 1.1.0 "), "1.1.0")
        self.assertIsNone(formal_release_version("v1.1.0"))

    def test_rejects_prerelease_draft_and_suffixed_tags(self):
        for tag in (
            "1.1.0-preview.1",
            "1.0.0-rc.1",
            "1.0.0-beta.1",
            "1.0.0-alpha.1",
            "nightly",
            "v1.1.0",
            "v1.0.0-beta.1",
            "1.1",
            "01.1.0",
        ):
            with self.subTest(tag=tag):
                self.assertIsNone(formal_release_version(tag))
        self.assertIsNone(formal_release_version("1.1.0", prerelease=True))
        self.assertIsNone(formal_release_version("1.1.0", draft=True))


class RecipientTests(unittest.TestCase):
    def test_parses_comma_separated_addresses(self):
        self.assertEqual(
            parse_recipients("ops@example.com, qa@example.com,ops@example.com"),
            ["ops@example.com", "qa@example.com"],
        )
        self.assertEqual(parse_recipients(""), [])
        self.assertEqual(parse_recipients(None), [])

    def test_rejects_invalid_addresses(self):
        with self.assertRaisesRegex(ValueError, "invalid address"):
            parse_recipients("not-an-email")


class PackageIdentityTests(unittest.TestCase):
    def test_binds_the_gnu_deb_digest_from_the_release_manifest(self):
        manifest = {
            "summary": {"version": "1.1.0", "release_profile": "stable", "publish_allowed": True},
            "files": [{"name": "rustfs-linux-x86_64-gnu-v1.1.0.deb", "sha256": "a" * 64}],
        }
        url, digest = package_identity(manifest, "1.1.0")
        self.assertEqual(url, "https://github.com/rustfs/rustfs/releases/download/1.1.0/rustfs-linux-x86_64-gnu-v1.1.0.deb")
        self.assertEqual(digest, "a" * 64)

    def test_rejects_a_manifest_for_another_version(self):
        manifest = {
            "summary": {"version": "1.0.7", "release_profile": "stable", "publish_allowed": True},
            "files": [{"name": "rustfs-linux-x86_64-gnu-v1.1.0.deb", "sha256": "a" * 64}],
        }
        with self.assertRaisesRegex(ValueError, "does not match"):
            package_identity(manifest, "1.1.0")

    def test_binds_the_published_1_1_0_complete_seal(self):
        manifest = Path(__file__).resolve().parent / "testdata" / "release-manifest-1.1.0.json"
        url, digest = published_seal_identity(
            manifest.read_bytes(),
            expected_digest="2cd7b4fd9513ea42401bb0f4ec3ce2413c74bf0e755c104408feff64b02b4d75",
            version="1.1.0",
            source_sha="6fcef9a75995e4e97ac5c65b07c06ab853b0b8af",
            tag_commit="6fcef9a75995e4e97ac5c65b07c06ab853b0b8af",
            tag_message="RustFS 1.1.0\nRelease manifest SHA-256: 2cd7b4fd9513ea42401bb0f4ec3ce2413c74bf0e755c104408feff64b02b4d75\n",
        )
        self.assertEqual(digest, "a8a36ec76297b852d129b32558c61209c8beec77ec23e64d59c331b876471e02")
        self.assertTrue(url.endswith("/rustfs-linux-x86_64-gnu-v1.1.0.deb"))

    def test_rejects_a_manifest_that_does_not_match_the_approved_digest(self):
        manifest = Path(__file__).resolve().parent / "testdata" / "release-manifest-1.1.0.json"
        with self.assertRaisesRegex(ValueError, "approved seal"):
            published_seal_identity(
                manifest.read_bytes(),
                expected_digest="0" * 64,
                version="1.1.0",
                source_sha="6fcef9a75995e4e97ac5c65b07c06ab853b0b8af",
                tag_commit="6fcef9a75995e4e97ac5c65b07c06ab853b0b8af",
                tag_message="RustFS 1.1.0\nRelease manifest SHA-256: " + ("0" * 64) + "\n",
            )


class ReceiverRetryTests(unittest.TestCase):
    identity = {
        "version": "1.1.0",
        "source_sha": "6fcef9a75995e4e97ac5c65b07c06ab853b0b8af",
        "package_url": "https://github.com/rustfs/rustfs/releases/download/1.1.0/rustfs-linux-x86_64-gnu-v1.1.0.deb",
        "package_sha256": "a8a36ec76297b852d129b32558c61209c8beec77ec23e64d59c331b876471e02",
    }

    def test_rerun_uses_latest_candidate_produced_by_the_same_run(self):
        run = {"id": 42, "run_attempt": 2}
        first = {"name": "functional-candidate-42-1"}
        second = {"name": "functional-candidate-42-2"}
        other = {"name": "functional-candidate-43-2"}
        self.assertEqual(receiver_artifact(run, [second, other, first]), second)
        self.assertEqual(receiver_artifact(run, [first, other]), first)
        self.assertIsNone(receiver_artifact(run, [dict(first, expired=True), other]))

    def test_after_dispatch_keep_waiting_for_a_new_run_but_record_its_failure(self):
        failed = {"status": "completed", "conclusion": "failure", "html_url": "old", "candidate": self.identity}
        self.assertEqual(receiver_retry_action([failed], self.identity, "old")["outcome"], "pending")
        self.assertEqual(receiver_retry_action([], self.identity, "")["action"], "wait")
        result = receiver_retry_action([dict(failed, html_url="new"), failed], self.identity, "old")
        self.assertEqual(result, {"action": "failed", "run_url": "new", "outcome": "failure"})

    def test_queued_receiver_without_identity_blocks_redispatch(self):
        queued = {"status": "queued", "html_url": "https://github.com/rustfs/auto-testing/actions/runs/1"}
        self.assertEqual(receiver_retry_action([queued], self.identity)["action"], "wait")
        running = dict(queued, status="in_progress", candidate={"manifest": self.identity})
        self.assertEqual(receiver_retry_action([queued, running], self.identity)["action"], "reuse")
        other = dict(running, candidate=dict(self.identity, version="1.1.1"))
        self.assertEqual(receiver_retry_action([other], self.identity)["action"], "dispatch")

    def test_reuses_a_successful_matching_receiver_run(self):
        decision = receiver_retry_action(
            [{
                "status": "completed",
                "conclusion": "success",
                "html_url": "https://github.com/rustfs/auto-testing/actions/runs/1",
                "candidate": dict(self.identity),
            }],
            self.identity,
        )
        self.assertEqual(decision["action"], "reuse")
        self.assertEqual(decision["outcome"], "success")

    def test_redispatches_after_a_failed_matching_run(self):
        decision = receiver_retry_action(
            [{
                "status": "completed",
                "conclusion": "failure",
                "html_url": "https://github.com/rustfs/auto-testing/actions/runs/2",
                "candidate": dict(self.identity),
            }],
            self.identity,
        )
        self.assertEqual(decision["action"], "dispatch")


class EmailDeliveryTests(unittest.TestCase):
    def test_skips_when_recipient_list_is_unset(self):
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# report\n", encoding="utf-8")
            result = deliver_email(report, "subject", env={})
        self.assertIn("TEST_REPORT_EMAIL_RECIPIENTS is not configured", result)

    def test_requires_smtp_settings_when_recipients_are_set(self):
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# report\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "TEST_REPORT_SMTP_HOST"):
                deliver_email(
                    report,
                    "subject",
                    env={"TEST_REPORT_EMAIL_RECIPIENTS": "ops@example.com"},
                )

    def test_sends_the_report_to_the_configured_recipients(self):
        sent = {}

        class FakeSMTP:
            def __init__(self, host, port, timeout=30, context=None):
                sent["host"] = host
                sent["port"] = port

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def starttls(self, context=None):
                sent["starttls"] = True

            def login(self, username, password):
                sent["username"] = username

            def send_message(self, message):
                sent["to"] = message["To"]
                sent["subject"] = message["Subject"]
                sent["body"] = message.get_content()

        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# nightly report\n", encoding="utf-8")
            result = deliver_email(
                report,
                "RustFS DST report",
                env={
                    "TEST_REPORT_EMAIL_RECIPIENTS": "ops@example.com,qa@example.com",
                    "TEST_REPORT_SMTP_HOST": "smtp.example.com",
                    "TEST_REPORT_SMTP_USERNAME": "mailer",
                    "TEST_REPORT_SMTP_PASSWORD": "secret",
                    "TEST_REPORT_EMAIL_FROM": "reports@example.com",
                },
                smtp_factory=FakeSMTP,
            )
        self.assertEqual(result, "emailed 2 recipient(s)")
        self.assertEqual(sent["host"], "smtp.example.com")
        self.assertEqual(sent["port"], 587)
        self.assertTrue(sent["starttls"])
        self.assertEqual(sent["to"], "ops@example.com, qa@example.com")
        self.assertIn("# nightly report", sent["body"])

    def test_partial_recipient_rejection_fails_delivery(self):
        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("nightly report", encoding="utf-8")
            for port in ("465", "587"):
                with self.subTest(port=port):
                    smtp = MagicMock()
                    client = smtp.return_value.__enter__.return_value
                    client.send_message.return_value = {"qa@example.com": (550, b"recipient refused")}
                    with self.assertRaises(smtplib.SMTPException) as exc:
                        deliver_email(
                            report, "RustFS DST report",
                            env={
                                "TEST_REPORT_EMAIL_RECIPIENTS": "ops@example.com,qa@example.com",
                                "TEST_REPORT_SMTP_HOST": "smtp.example.com",
                                "TEST_REPORT_SMTP_PORT": port,
                                "TEST_REPORT_SMTP_USERNAME": "mailer",
                                "TEST_REPORT_SMTP_PASSWORD": "secret",
                                "TEST_REPORT_EMAIL_FROM": "reports@example.com",
                            },
                            smtp_factory=smtp, smtp_ssl_factory=smtp,
                        )
                    client.send_message.assert_called_once()
                    self.assertNotIn("qa@example.com", str(exc.exception))

    def test_send_failure_is_reported(self):
        class FailingSMTP:
            def __init__(self, host, port, timeout=30, context=None):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def starttls(self, context=None):
                pass

            def login(self, username, password):
                pass

            def send_message(self, message):
                raise OSError("mailbox unavailable")

        with tempfile.TemporaryDirectory() as temp:
            report = Path(temp) / "report.md"
            report.write_text("# nightly report\n", encoding="utf-8")
            with self.assertRaisesRegex(OSError, "mailbox unavailable"):
                deliver_email(
                    report,
                    "RustFS DST report",
                    env={
                        "TEST_REPORT_EMAIL_RECIPIENTS": "ops@example.com",
                        "TEST_REPORT_SMTP_HOST": "smtp.example.com",
                        "TEST_REPORT_SMTP_USERNAME": "mailer",
                        "TEST_REPORT_SMTP_PASSWORD": "secret",
                        "TEST_REPORT_EMAIL_FROM": "reports@example.com",
                    },
                    smtp_factory=FailingSMTP,
                )


if __name__ == "__main__":
    unittest.main()
