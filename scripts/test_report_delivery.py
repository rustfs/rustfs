#!/usr/bin/env python3
"""Classify formal RustFS releases and deliver non-release test reports by email.

A formal release is a published GitHub Release whose tag is exactly x.y.z,
optionally prefixed with v. Prereleases, drafts, and any tag with a suffix
such as alpha, beta, rc, preview, or nightly are not formal releases.

Nightly and other non-release reports are emailed. The recipient list comes
from TEST_REPORT_EMAIL_RECIPIENTS. SMTP settings come from secrets named
TEST_REPORT_SMTP_HOST, TEST_REPORT_SMTP_PORT, TEST_REPORT_SMTP_USERNAME,
TEST_REPORT_SMTP_PASSWORD, and TEST_REPORT_EMAIL_FROM.
"""

from __future__ import annotations

import argparse
from email.message import EmailMessage
import os
from pathlib import Path
import re
import smtplib
import ssl
import sys


FORMAL_VERSION = re.compile(r"^(?:v)?((?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*))$")
RECIPIENT = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
EMAIL_ENV = (
    "TEST_REPORT_EMAIL_RECIPIENTS",
    "TEST_REPORT_SMTP_HOST",
    "TEST_REPORT_SMTP_USERNAME",
    "TEST_REPORT_SMTP_PASSWORD",
    "TEST_REPORT_EMAIL_FROM",
)


def formal_release_version(tag: str | None, *, prerelease: bool = False, draft: bool = False) -> str | None:
    """Return the x.y.z version when tag names a formal release, otherwise None."""
    if prerelease or draft or not isinstance(tag, str):
        return None
    match = FORMAL_VERSION.fullmatch(tag.strip())
    return match.group(1) if match else None


def parse_recipients(value: str | None) -> list[str]:
    if value is None:
        return []
    recipients = []
    seen = set()
    for item in value.split(","):
        address = item.strip()
        if not address:
            continue
        if RECIPIENT.fullmatch(address) is None:
            raise ValueError("TEST_REPORT_EMAIL_RECIPIENTS contains an invalid address")
        if address not in seen:
            recipients.append(address)
            seen.add(address)
    return recipients


def missing_email_settings(env: dict[str, str] | None = None) -> list[str]:
    source = os.environ if env is None else env
    missing = [name for name in EMAIL_ENV if not str(source.get(name, "")).strip()]
    return missing


def send_report_email(
    *,
    subject: str,
    body: str,
    recipients: list[str],
    host: str,
    port: int,
    username: str,
    password: str,
    sender: str,
    smtp_factory=smtplib.SMTP,
    smtp_ssl_factory=smtplib.SMTP_SSL,
) -> None:
    if not recipients:
        raise ValueError("TEST_REPORT_EMAIL_RECIPIENTS is empty")
    if not subject.strip() or not body.strip():
        raise ValueError("email subject and body are required")
    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message.set_content(body)
    context = ssl.create_default_context()
    if port == 465:
        with smtp_ssl_factory(host, port, context=context, timeout=30) as smtp:
            smtp.login(username, password)
            smtp.send_message(message)
        return
    with smtp_factory(host, port, timeout=30) as smtp:
        smtp.starttls(context=context)
        smtp.login(username, password)
        smtp.send_message(message)


def deliver_email(report_file: Path, subject: str, env: dict[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    recipients = parse_recipients(source.get("TEST_REPORT_EMAIL_RECIPIENTS"))
    if not recipients:
        return "skipped: TEST_REPORT_EMAIL_RECIPIENTS is not configured"
    missing = missing_email_settings(source)
    if missing:
        raise ValueError("missing email settings: " + ", ".join(missing))
    if not report_file.is_file():
        raise ValueError("report file is missing")
    body = report_file.read_text(encoding="utf-8")
    port_text = str(source.get("TEST_REPORT_SMTP_PORT") or "587").strip()
    if not port_text.isdigit() or not 1 <= int(port_text) <= 65535:
        raise ValueError("TEST_REPORT_SMTP_PORT must be a TCP port")
    send_report_email(
        subject=subject,
        body=body,
        recipients=recipients,
        host=str(source["TEST_REPORT_SMTP_HOST"]).strip(),
        port=int(port_text),
        username=str(source["TEST_REPORT_SMTP_USERNAME"]).strip(),
        password=str(source["TEST_REPORT_SMTP_PASSWORD"]),
        sender=str(source["TEST_REPORT_EMAIL_FROM"]).strip(),
    )
    return f"emailed {len(recipients)} recipient(s)"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    classify = sub.add_parser("classify", help="Print the formal x.y.z version or exit 1")
    classify.add_argument("--tag", required=True)
    classify.add_argument("--prerelease", action="store_true")
    classify.add_argument("--draft", action="store_true")
    email = sub.add_parser("email", help="Email one rendered report")
    email.add_argument("--report-file", required=True)
    email.add_argument("--subject", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "classify":
            version = formal_release_version(args.tag, prerelease=args.prerelease, draft=args.draft)
            if version is None:
                print("not a formal release", file=sys.stderr)
                return 1
            print(version)
            return 0
        print(deliver_email(Path(args.report_file), args.subject))
        return 0
    except (OSError, ValueError, smtplib.SMTPException) as exc:
        print(f"test report delivery failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
