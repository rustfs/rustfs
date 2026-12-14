#!/usr/bin/env python3
"""Render Jepsen and production DST case tables for the daily report publisher.

The publisher in rustfs/auto-testing wraps this Markdown. Case text stays
English and omits hostnames, addresses, and credentials.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import xml.etree.ElementTree as ElementTree


LANE_NAME = re.compile(r"^\d+x\d+-(?:hot|cold)-[a-z0-9]+(?:-[a-z0-9]+)*$")
COMPARISON_NAME = re.compile(r"^(\d+x\d+-[a-z0-9]+(?:-[a-z0-9]+)*)-comparison\.log$")
_IPV4 = re.compile(r"\b(?:(?:25[0-5]|2[0-4]\d|[01]?\d\d?)\.){3}(?:25[0-5]|2[0-4]\d|[01]?\d\d?)\b")
_IPV6 = re.compile(r"\b(?:[0-9a-fA-F]{1,4}:){2,7}[0-9a-fA-F]{1,4}\b")
_HOSTNAME = re.compile(r"\b(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,63}\b")
_TOKEN = re.compile(r"(?i)\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16})\b")
_SECRET_ASSIGN = re.compile(
    r"(?i)\b(password|passwd|secret(?:[_ -]?key)?|access[_ -]?key|token|api[_ -]?key)"
    r"(\s*[:=]\s*)(\"[^\"]*\"|'[^']*'|\S+)"
)
_URL = re.compile(r"https?://\S+")
_MAX_EVIDENCE_BYTES = 8_000_000


def sanitize_public(text: str) -> str:
    """Drop credentials, addresses, hostnames, and non-ASCII text."""
    text = _SECRET_ASSIGN.sub(r"\1\2[redacted]", text)
    text = _TOKEN.sub("[redacted]", text)
    text = _URL.sub("[redacted]", text)
    text = _IPV4.sub("[redacted]", text)
    text = _IPV6.sub("[redacted]", text)
    text = _HOSTNAME.sub("[redacted]", text)
    return "".join(ch if 32 <= ord(ch) <= 126 or ch == "\n" else " " for ch in text)


def _cell(value: str) -> str:
    cleaned = sanitize_public(value).replace("|", "/").replace("\n", " ")
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:160] or "-"


def _table(headers: list[str], rows: list[list[str]]) -> str:
    head = "| " + " | ".join(headers) + " |"
    rule = "| " + " | ".join("---" for _ in headers) + " |"
    body = ["| " + " | ".join(_cell(cell) for cell in row) + " |" for row in rows]
    return "\n".join([head, rule, *body])


def _read_limited(path: Path) -> str:
    if not path.is_file() or path.stat().st_size > _MAX_EVIDENCE_BYTES:
        return ""
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def top_level_valid(text: str) -> str | None:
    """Return the first depth-1 :valid? value, ignoring nested checkers and strings."""
    depth = 0
    in_string = False
    escape = False
    index = 0
    while index < len(text):
        char = text[index]
        if in_string:
            if escape:
                escape = False
            elif char == "\\":
                escape = True
            elif char == '"':
                in_string = False
            index += 1
            continue
        if char == '"':
            in_string = True
            index += 1
            continue
        if char == ";":
            newline = text.find("\n", index)
            index = len(text) if newline < 0 else newline + 1
            continue
        if char in "{[(":
            depth += 1
            index += 1
            continue
        if char in "}])":
            depth = max(0, depth - 1)
            index += 1
            continue
        if depth == 1 and text.startswith(":valid?", index):
            match = re.match(r":valid\?\s+(true|false|:unknown|nil)\b", text[index:])
            if match:
                return match.group(1)
        index += 1
    return None


def _lane_status(results_path: Path) -> tuple[str, str]:
    if not results_path.is_file():
        return "FAIL", "no checker result"
    verdict = top_level_valid(_read_limited(results_path))
    if verdict == "true":
        return "PASS", "checker valid"
    if verdict == "false":
        return "FAIL", "checker invalid"
    if verdict in {":unknown", "nil"}:
        return "UNKNOWN", "checker result unknown"
    return "FAIL", "no checker result"


def _comparison_status(text: str) -> tuple[str, str]:
    if "did not prove the same logical result" in text:
        return "FAIL", "hot and cold results differ"
    if "Execution error" in text or "Exception" in text:
        return "FAIL", "comparison did not finish"
    if text.strip():
        return "PASS", "hot and cold results match"
    return "FAIL", "comparison did not finish"


def _lane_directories(evidence: Path) -> list[Path]:
    if not evidence.is_dir():
        return []
    roots = [path for path in evidence.rglob("lanes") if path.is_dir()]
    found: list[Path] = []
    seen: set[Path] = set()
    for root in roots:
        for child in sorted(root.iterdir()):
            if child.is_dir() and LANE_NAME.fullmatch(child.name) and child not in seen:
                seen.add(child)
                found.append(child)
    if found:
        return found
    parents = sorted({
        path.parent for path in evidence.rglob("results.edn")
        if LANE_NAME.fullmatch(path.parent.name)
    })
    return parents


def render_jepsen_report(evidence: Path) -> str:
    """Build the Jepsen case table from expansion-gate evidence."""
    rows: list[list[str]] = []
    lanes = _lane_directories(evidence)
    lane_roots = {lane.parent for lane in lanes}
    for lane in lanes:
        status, reason = _lane_status(lane / "results.edn")
        rows.append([lane.name, status, reason])
    comparisons: list[tuple[str, str, str]] = []
    for root in sorted(lane_roots, key=lambda path: str(path)):
        for path in sorted(root.glob("*-comparison.log")):
            match = COMPARISON_NAME.fullmatch(path.name)
            if match is None:
                continue
            status, reason = _comparison_status(_read_limited(path))
            comparisons.append((f"equivalence {match.group(1)}", status, reason))
    for name, status, reason in comparisons:
        rows.append([name, status, reason])
    if not rows:
        return sanitize_public(
            "# RustFS Jepsen expansion gate\n\nNo case execution was recorded.\n"
        )
    passed = sum(row[1] == "PASS" for row in rows)
    failed = sum(row[1] == "FAIL" for row in rows)
    body = "\n".join([
        "# RustFS Jepsen expansion gate",
        "",
        "Each expansion scenario is one row. An equivalence row compares the hot and cold result for that scenario.",
        "",
        _table(["Case", "Status", "Reason"], rows),
        "",
        f"- Product result: {passed} passed, {failed} failed",
        "",
    ])
    return sanitize_public(body)


def _junit_cases(evidence: Path) -> list[list[str]]:
    rows: list[list[str]] = []
    if not evidence.is_dir():
        return rows
    for path in sorted(evidence.rglob("junit.xml")):
        text = _read_limited(path)
        if not text.strip():
            continue
        try:
            root = ElementTree.fromstring(text)
        except ElementTree.ParseError:
            continue
        for testcase in root.iter("testcase"):
            classname = testcase.get("classname") or ""
            name = testcase.get("name") or ""
            if classname.startswith("@") or name.startswith("@"):
                continue
            if not name:
                continue
            failure = testcase.find("failure")
            error = testcase.find("error")
            skipped = testcase.find("skipped")
            if failure is not None or error is not None:
                node = failure if failure is not None else error
                detail = (node.get("message") if node is not None else "") or (node.text if node is not None else "") or ""
                detail = detail.splitlines()[0] if detail.splitlines() else "failed"
                status, reason = "FAIL", detail or "failed"
            elif skipped is not None:
                status, reason = "SKIPPED", "skipped"
            else:
                status, reason = "PASS", "passed"
            duration = "-"
            raw_time = testcase.get("time")
            if raw_time:
                try:
                    seconds = float(raw_time)
                except ValueError:
                    seconds = -1
                if seconds >= 0 and seconds < 100_000:
                    duration = f"{seconds:.3f}s"
            rows.append([name, status, duration, reason])
    return rows


def render_dst_report(evidence: Path) -> str:
    """Build the production DST case table from nextest JUnit evidence."""
    rows = _junit_cases(evidence)
    if not rows:
        return sanitize_public(
            "# RustFS production DST report\n\nNo case execution was recorded.\n"
        )
    rows.sort(key=lambda row: row[0])
    passed = sum(row[1] == "PASS" for row in rows)
    failed = sum(row[1] == "FAIL" for row in rows)
    body = "\n".join([
        "# RustFS production DST report",
        "",
        "Production ecstore DST cases. Nextest setup scripts are omitted.",
        "",
        _table(["Case", "Status", "Duration", "Reason"], rows),
        "",
        f"- Product result: {passed} passed, {failed} failed",
        "",
    ])
    return sanitize_public(body)


def write_report(kind: str, evidence: Path, output: Path) -> None:
    report = render_jepsen_report(evidence) if kind == "jepsen" else render_dst_report(evidence)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(report, encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="kind", required=True)
    for name in ("jepsen", "dst"):
        command = subparsers.add_parser(name)
        command.add_argument("--evidence", type=Path, required=True)
        command.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        write_report(args.kind, args.evidence, args.output)
    except OSError as exc:
        print(f"daily report rendering failed: {exc.__class__.__name__}", flush=True)
        return 1
    print(f"Wrote {args.output}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
