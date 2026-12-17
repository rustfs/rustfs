#!/usr/bin/env python3
# Copyright 2024 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Preview and resume evidence-backed repairs of historical replica metadata."""

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
from http.client import HTTPException
import ipaddress
import json
import math
import os
from pathlib import Path
import sqlite3
import stat
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import UUID

ADMIN_PATH = "/rustfs/admin/v3/replication/legacy-metadata"
EVIDENCE_DIGEST = "x-rustfs-replication-evidence-sha256"
MAX_RECEIPT = 64 * 1024
VERIFIED_IDENTITIES = {"source_version", "recorded_target_version"}
MISSING_TAG_STATES = {"repair_candidate", "source_tagging_timestamp_unknown", "target_version_assigned"}
RETRY_STATUSES = {"target_unconfirmed", "target_unavailable"}
SCHEMA = """
CREATE TABLE IF NOT EXISTS job (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    scope TEXT NOT NULL, evidence_sha256 TEXT,
    key_marker TEXT, version_marker TEXT, scan_complete INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS versions (
    object_key TEXT NOT NULL, version_id TEXT NOT NULL, size INTEGER,
    preview TEXT NOT NULL, PRIMARY KEY (object_key, version_id)
);
CREATE TABLE IF NOT EXISTS actions (
    id INTEGER PRIMARY KEY, object_key TEXT NOT NULL, version_id TEXT NOT NULL,
    kind TEXT NOT NULL, target_version_id TEXT NOT NULL, evidence BLOB NOT NULL,
    body_size INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'not_in_inventory', detail TEXT,
    UNIQUE (object_key, version_id, kind)
);
"""


class BatchError(Exception):
    pass


class RequestError(BatchError):
    def __init__(self, reason, retryable):
        super().__init__(reason)
        self.retryable = retryable


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def object_version(value):
    try:
        version = UUID(value)
    except (ValueError, AttributeError, TypeError):
        return None
    return str(version) if version.int else None


def endpoint_origin(value):
    parsed = urlsplit(value)
    if not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        raise BatchError("endpoint must be an HTTP(S) origin without credentials or a URL path")
    local = parsed.hostname == "localhost"
    try:
        local = local or ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        pass
    if parsed.scheme != "https" and not (parsed.scheme == "http" and local):
        raise BatchError("use HTTPS for remote endpoints, or HTTP through a loopback tunnel")
    return value.rstrip("/")


def unique_keys(pairs):
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError("duplicate JSON key")
    return values


def receipt_row(body, scope):
    receipt = json.loads(body, object_pairs_hook=unique_keys)
    key, source, target, repair = (receipt[field] for field in ("key", "source", "target", "repair"))
    kind = repair["kind"]
    size = receipt["body_size"]
    source_id = object_version(source["version_id"])
    target_id = object_version(target["version_id"])
    if (
        receipt["source_release"] != "1.0.0-beta.11"
        or not isinstance(key, str) or not key or not key.startswith(scope["prefix"])
        or source["bucket"] != scope["bucket"] or not source_id or not target_id
        or not isinstance(target["bucket"], str) or not target["bucket"]
        or kind not in ("tags", "crc32")
        or type(size) is not int or not 0 <= size < 2**63
    ):
        raise ValueError("receipt is outside this job or has an unsupported repair")
    return key, source_id, kind, target_id, body, size


@contextmanager
def open_state(path, create=False):
    flags = os.O_RDONLY if not create else os.O_RDWR | os.O_CREAT
    with os.fdopen(os.open(path, flags | os.O_NOFOLLOW, 0o600), "rb") as fd:
        info = os.fstat(fd.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077 or info.st_nlink != 1:
            raise BatchError("state must be a private, regular file owned by the current user")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise BatchError("this state already has an active process") from exc
        db = sqlite3.connect(path)
        db.row_factory = sqlite3.Row
        try:
            db.executescript(SCHEMA)
            yield db
        finally:
            db.close()


def initialize(db, scope, receipts):
    encoded_scope = json.dumps(scope, sort_keys=True)
    job = db.execute("SELECT * FROM job").fetchone()
    if job and job["scope"] != encoded_scope:
        raise BatchError("endpoint, region, bucket, prefix or target ARN differs from the stored job")
    if job and receipts is None:
        return
    content_hash = hashlib.sha256()
    with db:
        if receipts:
            with receipts.open("rb") as stream:
                line_number = 0
                while raw := stream.readline(MAX_RECEIPT + 2):
                    line_number += 1
                    content_hash.update(raw)
                    body = raw.strip()
                    try:
                        if len(raw) > MAX_RECEIPT + 1 or len(body) > MAX_RECEIPT:
                            raise ValueError("receipt exceeds the API limit")
                        if not body:
                            continue
                        row = receipt_row(body, scope)
                        if not job:
                            db.execute(
                                "INSERT INTO actions (object_key,version_id,kind,target_version_id,evidence,body_size)"
                                " VALUES (?,?,?,?,?,?)",
                                row,
                            )
                    except (KeyError, TypeError, ValueError, sqlite3.IntegrityError) as exc:
                        raise BatchError(f"invalid or duplicate evidence on line {line_number}") from exc
        digest = content_hash.hexdigest() if receipts else None
        if job and digest != job["evidence_sha256"]:
            raise BatchError("receipt file differs from the stored job")
        if not job:
            db.execute("INSERT INTO job (id,scope,evidence_sha256) VALUES (1,?,?)", (encoded_scope, digest))


class Client:
    def __init__(self, scope, profile, rate, timeout):
        import botocore.session
        from botocore.config import Config

        self.session = botocore.session.Session(profile=profile)
        self.scope = scope
        self.interval = 1 / rate
        self.next_request = 0
        self.timeout = timeout
        self.opener = build_opener(NoRedirect())
        self.s3 = self.session.create_client(
            "s3", endpoint_url=scope["endpoint"], region_name=scope["region"],
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                          connect_timeout=timeout, read_timeout=timeout, retries={"total_max_attempts": 1}),
        )

    def pace(self):
        time.sleep(max(0, self.next_request - time.monotonic()))
        self.next_request = time.monotonic() + self.interval

    def list_page(self, marker, page_size):
        from botocore.exceptions import BotoCoreError, ClientError

        self.pace()
        args = {"Bucket": self.scope["bucket"], "Prefix": self.scope["prefix"], "MaxKeys": page_size}
        if marker[0] is not None:
            args["KeyMarker"] = marker[0]
        if marker[1] is not None:
            args["VersionIdMarker"] = marker[1]
        try:
            return self.s3.list_object_versions(**args)
        except ClientError as exc:
            raise BatchError("could not list source versions, HTTP " + str(exc.response["ResponseMetadata"]["HTTPStatusCode"])) from exc
        except BotoCoreError as exc:
            raise BatchError("could not list source versions") from exc

    def inspect(self, key, version, evidence=None):
        from botocore.auth import S3SigV4Auth
        from botocore.awsrequest import AWSRequest

        self.pace()
        query = urlencode(dict(bucket=self.scope["bucket"], key=key, versionId=version, arn=self.scope["arn"]), quote_via=quote)
        url = f'{self.scope["endpoint"]}{ADMIN_PATH}?{query}'
        method = "GET" if evidence is None else "POST"
        headers = {} if evidence is None else {
            "Content-Type": "application/json",
            EVIDENCE_DIGEST: hashlib.sha256(evidence).hexdigest(),
        }
        credentials = self.session.get_credentials()
        if credentials is None:
            raise BatchError("no AWS credentials for the source endpoint")
        request = AWSRequest(method=method, url=url, data=evidence, headers=headers)
        S3SigV4Auth(credentials.get_frozen_credentials(), "s3", self.scope["region"]).add_auth(request)
        return self._read_report(Request(url, data=evidence, headers=dict(request.headers.items()), method=method), version)

    def _read_report(self, request, version):
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                data = response.read(MAX_RECEIPT + 1)
                length = response.headers.get("Content-Length")
            if len(data) > MAX_RECEIPT or (length is not None and len(data) != int(length)):
                raise ValueError("unexpected response length")
            result = json.loads(data)
            if not isinstance(result, dict) or result.get("source_version_id") != version:
                raise ValueError("unexpected response")
        except HTTPError as exc:
            with exc:
                if exc.code in (401, 403):
                    raise BatchError(f"source authorization failed (HTTP {exc.code})") from exc
                raise RequestError(f"http_{exc.code}", exc.code in {408, 429} or exc.code >= 500) from exc
        except (HTTPException, URLError, OSError, ValueError) as exc:
            raise RequestError("invalid_response_or_transport_error", True) from exc
        return result


def action_preview(action, report):
    kind = action["kind"]
    identity = report.get("version_identity")
    if identity not in VERIFIED_IDENTITIES:
        return "manual", report.get("reason", identity or "source_or_target_unverified")
    if report.get("target_version_id") != action["target_version_id"]:
        return "manual", "target_version_mapping_changed"
    if kind == "tags":
        state = report.get("tags")
        if state == "equal":
            return "already_consistent", state
        if state in MISSING_TAG_STATES:
            return "ready", state
        return "manual", state or "tags_unverified"
    if report.get("target_object_lock_active") is True:
        return "protected", "active_retention_or_legal_hold"
    crc = next((item for item in report.get("checksums", []) if item["algorithm"] == "crc32"), {})
    if crc.get("user_metadata") == "absent" and crc.get("protocol") == "match":
        return "already_consistent", "crc32_already_matches"
    if crc.get("user_metadata") == "possible_legacy_artifact" and crc.get("protocol") in {"match", "missing_on_target"}:
        return "ready", "crc32_artifact_with_receipt"
    return "manual", "crc32_not_proven_repairable"


def scan_page(db, client, page_size):
    job = db.execute("SELECT * FROM job").fetchone()
    if job["scan_complete"]:
        return False
    marker = (job["key_marker"], job["version_marker"])
    page = client.list_page(marker, page_size)
    next_marker = (page.get("NextKeyMarker"), page.get("NextVersionIdMarker"))
    truncated = page["IsTruncated"]
    if truncated and (not next_marker[0] or marker == next_marker):
        raise BatchError("source pagination did not advance")
    with db:
        for field in ("Versions", "DeleteMarkers"):
            for row in page.get(field, []):
                key, version = row["Key"], row["VersionId"]
                canonical = object_version(version)
                if field == "DeleteMarkers":
                    report = {"reason": "delete_marker"}
                elif not canonical:
                    report = {"reason": "unnamed_or_unsupported_source_version"}
                else:
                    version = canonical
                    try:
                        report = client.inspect(key, version)
                    except RequestError as exc:
                        if exc.retryable:
                            raise
                        report = {"reason": str(exc)}
                    if report.get("version_identity") == "target_unavailable":
                        raise RequestError("target_unavailable", True)
                db.execute("INSERT OR IGNORE INTO versions VALUES (?,?,?,?)", (key, version, row.get("Size"), json.dumps(report)))
                for action in db.execute("SELECT * FROM actions WHERE object_key=? AND version_id=?", (key, version)):
                    status, detail = action_preview(action, report)
                    db.execute("UPDATE actions SET status=?, detail=? WHERE id=?", (status, detail, action["id"]))
        db.execute("UPDATE job SET key_marker=?,version_marker=?,scan_complete=?", (*next_marker, not truncated))
    return truncated


def apply_batch(db, client, limit):
    job = db.execute("SELECT scan_complete FROM job").fetchone()
    if not job or not job["scan_complete"]:
        raise BatchError("complete the read-only preview before applying repairs")
    actions = db.execute(
        "SELECT * FROM actions WHERE status IN ('ready','retry','in_progress') ORDER BY id LIMIT ?", (limit,)
    ).fetchall()
    retry_needed = False
    for action in actions:
        with db:
            db.execute("UPDATE actions SET status='in_progress', detail=NULL WHERE id=?", (action["id"],))
        try:
            response = client.inspect(action["object_key"], action["version_id"], action["evidence"])
            outcome = response.get("audited_repair")
            if response.get("version_identity") == "target_unavailable":
                status, detail = "retry", "target_unavailable"
            elif response.get("target_version_id") != action["target_version_id"]:
                status = "manual"
                detail = "live_target_version_not_confirmed"
            elif outcome == "repaired":
                status, detail = "verified", "server_verified_exact_version"
            elif outcome in RETRY_STATUSES:
                status, detail = "retry", outcome
            else:
                status, detail = "manual", outcome or "audited_repair_unavailable"
        except RequestError as exc:
            status, detail = ("retry" if exc.retryable else "manual"), str(exc)
        except BatchError:
            # Missing or rejected credentials did not authorize this attempt.
            # An older in-progress action may still need replay.
            with db:
                db.execute("UPDATE actions SET status=?, detail=? WHERE id=?",
                           (action["status"], action["detail"], action["id"]))
            raise
        retry_needed |= status == "retry"
        with db:
            db.execute("UPDATE actions SET status=?, detail=? WHERE id=?", (status, detail, action["id"]))
    return retry_needed


def summarize_actions(db):
    summary = {}
    for row in db.execute("SELECT status, body_size FROM actions"):
        counts = summary.setdefault(row["status"], {"count": 0, "payload_bytes_per_copy": 0})
        counts["count"] += 1
        counts["payload_bytes_per_copy"] += row["body_size"]
    return summary


def emit_report(db):
    job = db.execute("SELECT scan_complete FROM job").fetchone()
    if not job:
        raise BatchError("no batch job exists")
    print(json.dumps({"type": "summary", "scan_complete": bool(job["scan_complete"]),
                      "versions": db.execute("SELECT COUNT(*) FROM versions").fetchone()[0],
                      "actions": summarize_actions(db)}))
    for row in db.execute("SELECT * FROM versions ORDER BY object_key,version_id"):
        preview = json.loads(row["preview"])
        actions = [dict(action) for action in db.execute(
            "SELECT kind,target_version_id,status,detail,body_size FROM actions WHERE object_key=? AND version_id=? ORDER BY kind",
            (row["object_key"], row["version_id"]),
        )]
        needs_evidence = []
        if preview.get("tags") not in (None, "equal") and not any(action["kind"] == "tags" for action in actions):
            needs_evidence.append("tags")
        for checksum in preview.get("checksums", []):
            if checksum["user_metadata"] == "possible_legacy_artifact" and not any(
                action["kind"] == checksum["algorithm"] for action in actions
            ):
                needs_evidence.append(checksum["algorithm"])
        print(json.dumps({"type": "version", "key": row["object_key"], "version_id": row["version_id"],
                          "size": row["size"], "preview": preview, "actions": actions,
                          "requires_review": needs_evidence}))
    for row in db.execute(
        "SELECT object_key AS key,version_id,kind,target_version_id,status FROM actions WHERE status='not_in_inventory'"
    ):
        print(json.dumps({"type": "receipt", **dict(row)}))


def positive(value):
    parsed = float(value)
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive finite number")
    return parsed


def bounded_int(value, lower, upper):
    parsed = int(value)
    if not lower <= parsed <= upper:
        raise argparse.ArgumentTypeError(f"must be between {lower} and {upper}")
    return parsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path, help="private SQLite checkpoint")
    modes = parser.add_subparsers(dest="mode", required=True)
    preview = modes.add_parser("preview")
    apply = modes.add_parser("apply")
    modes.add_parser("report")
    for command in (preview, apply):
        command.add_argument("--profile", help="AWS SDK source credentials profile")
        command.add_argument("--rate", type=positive, default=5, help="maximum API requests per second")
        command.add_argument("--timeout", type=positive, default=300, help="request timeout in seconds")
    preview.add_argument("--endpoint", required=True)
    preview.add_argument("--region", default="us-east-1")
    preview.add_argument("--bucket", required=True)
    preview.add_argument("--prefix", default="")
    preview.add_argument("--arn", required=True)
    preview.add_argument("--receipts", type=Path, help="one original signed-admin repair evidence object per JSONL line")
    preview.add_argument("--page-size", type=lambda value: bounded_int(value, 1, 1000), default=100)
    preview.add_argument("--max-pages", type=lambda value: bounded_int(value, 1, 2**31 - 1))
    apply.add_argument("--limit", type=lambda value: bounded_int(value, 1, 10_000), default=100)
    args = parser.parse_args()

    try:
        with open_state(args.state, create=args.mode == "preview") as db:
            if args.mode == "preview":
                scope = dict(endpoint=endpoint_origin(args.endpoint), region=args.region, bucket=args.bucket,
                             prefix=args.prefix, arn=args.arn)
                initialize(db, scope, args.receipts)
                client = Client(scope, args.profile, args.rate, args.timeout)
                remaining = args.max_pages
                while (remaining is None or remaining > 0) and scan_page(db, client, args.page_size):
                    if remaining is not None:
                        remaining -= 1
            elif args.mode == "apply":
                job = db.execute("SELECT scope FROM job").fetchone()
                if not job:
                    raise BatchError("no batch job exists")
                client = Client(json.loads(job["scope"]), args.profile, args.rate, args.timeout)
                if apply_batch(db, client, args.limit):
                    return 2
            else:
                emit_report(db)
    except (BatchError, OSError, sqlite3.Error) as exc:
        print(f"legacy replica batch: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
