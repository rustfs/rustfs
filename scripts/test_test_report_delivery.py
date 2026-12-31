#!/usr/bin/env python3
"""Contract tests for formal-release classification and nightly report email."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from test_report_delivery import deliver_email, formal_release_version, parse_recipients


class FormalReleaseTests(unittest.TestCase):
    def test_accepts_only_plain_xyz_releases(self):
        self.assertEqual(formal_release_version("1.0.7"), "1.0.7")
        self.assertEqual(formal_release_version("v1.1.0"), "1.1.0")
        self.assertEqual(formal_release_version(" 1.1.0 "), "1.1.0")

    def test_rejects_prerelease_draft_and_suffixed_tags(self):
        for tag in (
            "1.1.0-preview.1",
            "1.0.0-rc.1",
            "1.0.0-beta.1",
            "1.0.0-alpha.1",
            "nightly",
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


if __name__ == "__main__":
    unittest.main()
