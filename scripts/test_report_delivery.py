#!/usr/bin/env python3
"""Classify formal RustFS releases and deliver non-release test reports by email.

A formal release is a published GitHub Release whose tag is exactly x.y.z.
A leading v is rejected so the tag, Git ref, and download URL stay identical.
Prereleases, drafts, and any tag with a suffix such as alpha, beta, rc,
preview, or nightly are not formal releases.

Nightly and other non-release reports are emailed. The recipient list comes
from TEST_REPORT_EMAIL_RECIPIENTS. SMTP settings come from secrets named
TEST_REPORT_SMTP_HOST, TEST_REPORT_SMTP_PORT, TEST_REPORT_SMTP_USERNAME,
TEST_REPORT_SMTP_PASSWORD, and TEST_REPORT_EMAIL_FROM.
"""

from __future__ import annotations

import argparse
import base64
from email.message import EmailMessage
import hashlib
import json
import os
from pathlib import Path
import re
import smtplib
import ssl
import sys


FORMAL_VERSION = re.compile(r"^((?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*))$")
PACKAGE_NAME = "rustfs-linux-x86_64-gnu-v{version}.deb"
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


def package_identity(manifest: dict, version: str) -> tuple[str, str]:
    """Return the manifest-bound Debian URL and SHA-256 for a formal release."""
    if formal_release_version(version) != version:
        raise ValueError("package identity requires a bare x.y.z version")
    summary = manifest.get("summary") if isinstance(manifest, dict) else None
    if not isinstance(summary, dict) or summary.get("version") != version:
        raise ValueError("release manifest version does not match the release tag")
    if summary.get("release_profile") != "stable" or summary.get("publish_allowed") is not True:
        raise ValueError("release manifest is not a publishable stable release")
    files = manifest.get("files")
    if not isinstance(files, list):
        raise ValueError("release manifest files are missing")
    name = PACKAGE_NAME.format(version=version)
    matches = [item for item in files if isinstance(item, dict) and item.get("name") == name]
    if len(matches) != 1:
        raise ValueError("release manifest does not contain exactly one GNU amd64 Debian package")
    digest = matches[0].get("sha256")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise ValueError("release manifest package SHA-256 is invalid")
    url = f"https://github.com/rustfs/rustfs/releases/download/{version}/{name}"
    return url, digest


def published_seal_identity(
    manifest_bytes: bytes,
    *,
    expected_digest: str,
    version: str,
    source_sha: str,
    tag_commit: str,
    tag_message: str,
) -> tuple[str, str]:
    """Bind a downloaded release manifest to the approved publication seal."""
    if formal_release_version(version) != version:
        raise ValueError("published seal requires a bare x.y.z version")
    if re.fullmatch(r"[0-9a-f]{64}", expected_digest or "") is None:
        raise ValueError("approved manifest SHA-256 is invalid")
    digest = hashlib.sha256(manifest_bytes).hexdigest()
    if digest != expected_digest:
        raise ValueError("downloaded release manifest does not match the approved seal")
    if f"Release manifest SHA-256: {expected_digest}" not in tag_message:
        raise ValueError("release tag does not record the approved manifest SHA-256")
    if tag_commit != source_sha or re.fullmatch(r"[0-9a-f]{40}", source_sha or "") is None:
        raise ValueError("release tag commit does not match the approved source")
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    summary = manifest.get("summary") if isinstance(manifest, dict) else None
    candidate = manifest.get("candidate") if isinstance(manifest, dict) else None
    product = None
    if isinstance(summary, dict):
        product = summary.get("product_commit")
    if product != source_sha or not isinstance(candidate, dict) or candidate.get("product_commit") != source_sha:
        raise ValueError("release manifest source does not match the approved source")
    return package_identity(manifest, version)


def receiver_artifact(run: dict, artifacts: list[dict]) -> dict | None:
    """A downstream-only rerun retains the most recent prepare artifact for that run."""
    names = {item["name"]: item for item in artifacts if not item.get("expired")}
    for attempt in range(run["run_attempt"], 0, -1):
        name = f"functional-candidate-{run['id']}-{attempt}"
        if name in names:
            return names[name]
    return None


def receiver_retry_action(runs: list[dict], identity: dict[str, str], prior_failure: str | None = None) -> dict[str, str]:
    """Choose whether a formal-release dispatch should reuse an existing receiver run."""
    matches = []
    pending = None
    for run in runs:
        candidate = run.get("candidate") if isinstance(run, dict) else None
        if isinstance(candidate, dict) and isinstance(candidate.get("manifest"), dict):
            candidate = candidate["manifest"]
        if not isinstance(candidate, dict):
            if isinstance(run, dict) and run.get("status") != "completed":
                pending = run
            continue
        if (
            candidate.get("version") == identity["version"]
            and candidate.get("source_sha") == identity["source_sha"]
            and candidate.get("package_url") == identity["package_url"]
            and candidate.get("package_sha256") == identity["package_sha256"]
        ):
            matches.append(run)
    for run in matches:
        if run.get("status") != "completed":
            return {
                "action": "reuse",
                "run_url": str(run.get("html_url") or ""),
                "outcome": str(run.get("status") or "in_progress"),
            }
    for run in matches:
        if run.get("conclusion") == "success":
            return {
                "action": "reuse",
                "run_url": str(run.get("html_url") or ""),
                "outcome": "success",
            }
    if pending is not None:
        return {"action": "wait", "run_url": pending["html_url"], "outcome": "identity_pending"}
    failed = matches[0] if matches else {}
    url = failed.get("html_url", "")
    if prior_failure is not None and (not url or url == prior_failure):
        return {"action": "wait", "run_url": "", "outcome": "pending"}
    return {
        "action": "dispatch" if prior_failure is None else "failed",
        "run_url": url,
        "outcome": failed.get("conclusion", ""),
    }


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


def daily_payload(report: bytes, message: str, previous: dict | None) -> dict[str, str]:
    """Replace the nightly prefix, retaining the release publisher's sections."""
    payload = {"message": message}
    if previous is not None:
        if not previous.get("sha") or previous.get("encoding") != "base64":
            raise ValueError("existing daily report content unavailable")
        old = base64.b64decode("".join(previous["content"].split()), validate=True)
        section = re.search(rb"(?m)^<!-- daily-report-section ", old)
        if section:
            report = report.rstrip(b"\n") + b"\n\n" + old[section.start():]
        payload["sha"] = previous["sha"]
    payload["content"] = base64.b64encode(report).decode("ascii")
    return payload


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
    connection = smtp_ssl_factory(host, port, context=context, timeout=30) if port == 465 else smtp_factory(host, port, timeout=30)
    with connection as smtp:
        if port != 465:
            smtp.starttls(context=context)
        smtp.login(username, password)
        refused = smtp.send_message(message)
        if refused:
            raise smtplib.SMTPException(f"SMTP refused {len(refused)} of {len(recipients)} recipients")


def deliver_email(
    report_file: Path,
    subject: str,
    env: dict[str, str] | None = None,
    smtp_factory=smtplib.SMTP,
    smtp_ssl_factory=smtplib.SMTP_SSL,
) -> str:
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
        smtp_factory=smtp_factory,
        smtp_ssl_factory=smtp_ssl_factory,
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
    daily = sub.add_parser("daily-payload", help="Merge a nightly report with the current GitHub Contents response on stdin")
    daily.add_argument("--report-file", required=True)
    daily.add_argument("--message", required=True)
    package = sub.add_parser("package", help="Print the manifest-bound package URL and SHA-256")
    package.add_argument("--manifest", required=True)
    package.add_argument("--version", required=True)
    seal = sub.add_parser("seal", help="Bind a release manifest to the approved publication seal")
    seal.add_argument("--manifest", required=True)
    seal.add_argument("--digest", required=True)
    seal.add_argument("--version", required=True)
    seal.add_argument("--source-sha", required=True)
    seal.add_argument("--tag-commit", required=True)
    seal.add_argument("--tag-message", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "classify":
            version = formal_release_version(args.tag, prerelease=args.prerelease, draft=args.draft)
            if version is None:
                print("not a formal release", file=sys.stderr)
                return 1
            print(version)
            return 0
        if args.command == "package":
            manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
            url, digest = package_identity(manifest, args.version)
            print(url)
            print(digest)
            return 0
        if args.command == "seal":
            url, digest = published_seal_identity(
                Path(args.manifest).read_bytes(),
                expected_digest=args.digest,
                version=args.version,
                source_sha=args.source_sha,
                tag_commit=args.tag_commit,
                tag_message=args.tag_message,
            )
            print(url)
            print(digest)
            return 0
        if args.command == "daily-payload":
            print(json.dumps(daily_payload(Path(args.report_file).read_bytes(), args.message, json.load(sys.stdin))))
            return 0
        print(deliver_email(Path(args.report_file), args.subject))
        return 0
    except (OSError, ValueError, smtplib.SMTPException) as exc:
        print(f"test report delivery failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
