#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Fail-closed verifier for external release-cert-verdict.json artifacts.

Verifies `release-cert-verdict.json` (`schema_version: 1`, emitted by
`rustfs/auto-testing/scripts/release_gate/cert_gate.py`) against a frozen
RustFS release candidate (`inputs.json`, `linux-manifest.json`,
`candidate-manifest.json`, or explicit `--version`/`--source-sha`/
`--package-sha256` flags).

Zero third-party dependencies (Python 3.9+ stdlib only).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import math
from pathlib import Path
import re
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple

UTC = timezone.utc
SCHEMA_VERSION = 1
DEFAULT_MAX_AGE_HOURS = 168.0
MAX_FUTURE_SKEW_MINUTES = 15.0
MAX_JSON_BYTES = 4 * 1024 * 1024
DEFAULT_LINUX_TARGET = "linux-x86_64-gnu"

HEX40 = re.compile(r"[0-9a-f]{40}\Z")
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
VERSION_RE = re.compile(
    r"v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-(?:alpha|beta|rc)\.(0|[1-9][0-9]*))?\Z"
)
LINUX_TARGETS: Tuple[str, ...] = (
    "linux-x86_64-musl",
    "linux-aarch64-musl",
    "linux-x86_64-gnu",
    "linux-aarch64-gnu",
)

ALL_GATES: Tuple[str, ...] = (
    "gate_1_dst",
    "gate_2_crash_fault",
    "gate_3_jepsen",
    "gate_4_protocol_ecosystem",
    "gate_5_rolling_upgrade",
    "gate_6_soak_72h",
    "gate_7_scale_edge",
    "gate_8_security_worm",
    "gate_9_perf_baseline",
    "gate_10_supply_chain",
)

PROFILES: Dict[str, Tuple[str, ...]] = {
    "rc-full": ALL_GATES,
    "spot-cert": (
        "gate_2_crash_fault",
        "gate_4_protocol_ecosystem",
        "gate_6_soak_72h",
    ),
    "nightly": (
        "gate_1_dst",
        "gate_2_crash_fault",
        "gate_4_protocol_ecosystem",
        "gate_8_security_worm",
    ),
    "weekly": (
        "gate_1_dst",
        "gate_2_crash_fault",
        "gate_3_jepsen",
        "gate_4_protocol_ecosystem",
        "gate_6_soak_72h",
        "gate_8_security_worm",
        "gate_9_perf_baseline",
    ),
    "custom": (),
}

GATE_ALIASES: Dict[str, str] = {
    "gate_1": "gate_1_dst",
    "gate-1": "gate_1_dst",
    "gate-1-dst": "gate_1_dst",
    "dst": "gate_1_dst",
    "rustfs-dst": "gate_1_dst",
    "gate_2": "gate_2_crash_fault",
    "gate-2": "gate_2_crash_fault",
    "gate-2-crash-fault": "gate_2_crash_fault",
    "crash": "gate_2_crash_fault",
    "crash-consistency": "gate_2_crash_fault",
    "crash_fault": "gate_2_crash_fault",
    "gate_3": "gate_3_jepsen",
    "gate-3": "gate_3_jepsen",
    "gate-3-jepsen": "gate_3_jepsen",
    "jepsen": "gate_3_jepsen",
    "rustfs-jepsen": "gate_3_jepsen",
    "gate_4": "gate_4_protocol_ecosystem",
    "gate-4": "gate_4_protocol_ecosystem",
    "gate_4_protocol": "gate_4_protocol_ecosystem",
    "gate-4-protocol": "gate_4_protocol_ecosystem",
    "gate-4-protocol-ecosystem": "gate_4_protocol_ecosystem",
    "protocol": "gate_4_protocol_ecosystem",
    "ecosystem": "gate_4_protocol_ecosystem",
    "s3-ecosystem": "gate_4_protocol_ecosystem",
    "gate_5": "gate_5_rolling_upgrade",
    "gate-5": "gate_5_rolling_upgrade",
    "gate-5-rolling-upgrade": "gate_5_rolling_upgrade",
    "rolling-upgrade": "gate_5_rolling_upgrade",
    "upgrade": "gate_5_rolling_upgrade",
    "gate_6": "gate_6_soak_72h",
    "gate-6": "gate_6_soak_72h",
    "gate-6-soak-72h": "gate_6_soak_72h",
    "soak": "gate_6_soak_72h",
    "soak-72h": "gate_6_soak_72h",
    "gate_7": "gate_7_scale_edge",
    "gate-7": "gate_7_scale_edge",
    "gate-7-scale-edge": "gate_7_scale_edge",
    "scale": "gate_7_scale_edge",
    "scale-edge": "gate_7_scale_edge",
    "gate_8": "gate_8_security_worm",
    "gate-8": "gate_8_security_worm",
    "gate-8-security-worm": "gate_8_security_worm",
    "security": "gate_8_security_worm",
    "worm": "gate_8_security_worm",
    "gate_9": "gate_9_perf_baseline",
    "gate-9": "gate_9_perf_baseline",
    "gate-9-perf-baseline": "gate_9_perf_baseline",
    "perf": "gate_9_perf_baseline",
    "perf-baseline": "gate_9_perf_baseline",
    "gate_10": "gate_10_supply_chain",
    "gate-10": "gate_10_supply_chain",
    "gate-10-supply-chain": "gate_10_supply_chain",
    "supply-chain": "gate_10_supply_chain",
}


def _finding(code: str, message: str, gate_id: Optional[str] = None) -> Dict[str, Any]:
    item: Dict[str, Any] = {"code": code, "message": message}
    if gate_id is not None:
        item["gate_id"] = gate_id
    return item


def _is_strict_int(value: object) -> bool:
    return type(value) is int


def _is_strict_bool(value: object) -> bool:
    return type(value) is bool


def canonicalize_gate_id(raw: object) -> Optional[str]:
    """Normalize a gate ID or known alias into one of ALL_GATES."""
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip().lower()
    if cleaned in ALL_GATES:
        return cleaned
    normalized = cleaned.replace("-", "_")
    if normalized in ALL_GATES:
        return normalized
    return GATE_ALIASES.get(cleaned) or GATE_ALIASES.get(normalized)


def resolve_required_gates(profile: str, extra_gates: Sequence[str] = ()) -> List[str]:
    """Resolve the ordered list of required gates for a profile and optional CSV overrides."""
    if profile not in PROFILES:
        raise ValueError(f"unknown certification profile {profile!r}; expected one of: {', '.join(PROFILES)}")
    required: List[str] = list(PROFILES[profile])
    for raw in extra_gates:
        if not isinstance(raw, str):
            raise ValueError(f"invalid gate selector: {raw!r}")
        for token in raw.split(","):
            item = token.strip()
            if not item:
                continue
            canonical = canonicalize_gate_id(item)
            if canonical is None:
                raise ValueError(f"unknown gate identifier: {item!r}")
            if canonical not in required:
                required.append(canonical)
    if not required:
        raise ValueError("at least one required gate must be selected (use --profile or --require-gate)")
    order = {gid: idx for idx, gid in enumerate(ALL_GATES)}
    return sorted(required, key=lambda gid: order[gid])


def _read_regular_bytes(path: Path) -> Tuple[Optional[bytes], Optional[str], Optional[str]]:
    """Read a regular, non-symlink file within MAX_JSON_BYTES and compute its SHA-256."""
    if path.is_symlink():
        return None, None, f"refusing to read symlink: {path}"
    if not path.exists():
        return None, None, f"file not found: {path}"
    if not path.is_file():
        return None, None, f"path is not a regular file: {path}"
    try:
        stat = path.stat()
    except OSError as exc:
        return None, None, f"cannot stat file {path}: {exc}"
    if stat.st_size == 0:
        return None, None, f"file is empty: {path}"
    if stat.st_size > MAX_JSON_BYTES:
        return None, None, f"file exceeds {MAX_JSON_BYTES} byte limit: {path}"
    try:
        data = path.read_bytes()
    except OSError as exc:
        return None, None, f"cannot read file {path}: {exc}"
    if len(data) > MAX_JSON_BYTES:
        return None, None, f"file exceeds {MAX_JSON_BYTES} byte limit: {path}"
    return data, hashlib.sha256(data).hexdigest(), None


def _parse_unique_json_object(raw_bytes: bytes, label: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Parse UTF-8 JSON bytes into a dict, rejecting duplicate keys and non-objects."""
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        return None, f"{label} is not valid UTF-8: {exc}"

    def _no_duplicate_keys(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
        result: Dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key {key!r}")
            result[key] = value
        return result

    try:
        parsed = json.loads(text, object_pairs_hook=_no_duplicate_keys)
    except (json.JSONDecodeError, ValueError) as exc:
        return None, f"{label} is not valid JSON: {exc}"
    if not isinstance(parsed, dict):
        return None, f"{label} must be a JSON object, got {type(parsed).__name__}"
    return parsed, None


def parse_strict_utc(raw: object) -> Tuple[Optional[datetime], Optional[str]]:
    """Parse a strict ISO-8601 UTC timestamp (`Z` or `+00:00`/`-00:00` only)."""
    if not isinstance(raw, str) or not raw:
        return None, "timestamp must be a non-empty UTC ISO-8601 string"
    if raw != raw.strip():
        return None, f"timestamp must not contain leading or trailing whitespace: {raw!r}"
    text = raw
    if "T" not in text:
        return None, f"timestamp must include a 'T' date-time separator: {raw!r}"
    if text.endswith("Z"):
        normalized = text[:-1] + "+00:00"
    elif text.endswith(("+00:00", "-00:00")):
        normalized = text
    else:
        return None, f"timestamp must be explicit UTC ('Z' or '+00:00'): {raw!r}"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None, f"invalid ISO-8601 UTC timestamp: {raw!r}"
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        return None, f"timestamp must have zero UTC offset: {raw!r}"
    return parsed.astimezone(UTC), None


def _check_timestamp_freshness(
    raw: object,
    *,
    now_utc: datetime,
    max_age_hours: float,
    label: str,
    gate_id: Optional[str] = None,
) -> Tuple[Optional[str], Optional[float], List[Dict[str, Any]]]:
    parsed, err = parse_strict_utc(raw)
    if err is not None or parsed is None:
        return None, None, [_finding("INVALID_TIMESTAMP", f"{label}: {err}", gate_id=gate_id)]
    delta_seconds = (now_utc - parsed).total_seconds()
    age_hours = round(delta_seconds / 3600.0, 4)
    findings: List[Dict[str, Any]] = []
    if delta_seconds < -(MAX_FUTURE_SKEW_MINUTES * 60.0):
        findings.append(
            _finding(
                "FUTURE_TIMESTAMP",
                f"{label} timestamp {parsed.isoformat()} is {abs(delta_seconds) / 60.0:.1f}m ahead of clock "
                f"(limit {MAX_FUTURE_SKEW_MINUTES:.0f}m)",
                gate_id=gate_id,
            )
        )
    elif delta_seconds > max_age_hours * 3600.0:
        findings.append(
            _finding(
                "STALE_VERDICT",
                f"{label} age {delta_seconds / 3600.0:.2f}h exceeds max_age_hours={max_age_hours:.2f}h",
                gate_id=gate_id,
            )
        )
    return parsed.isoformat(), age_hours, findings


def _merge_candidate_field(
    merged: Dict[str, str],
    field: str,
    value: Optional[str],
    source: str,
    findings: List[Dict[str, Any]],
) -> None:
    if value is None:
        return
    existing = merged.get(field)
    if existing is not None and existing != value:
        findings.append(
            _finding(
                "CANDIDATE_CONFLICT",
                f"conflicting expected {field} from {source}: {value!r} != {existing!r}",
            )
        )
        return
    merged[field] = value


def resolve_expected_candidate(
    *,
    inputs_path: Optional[Path] = None,
    linux_manifest_path: Optional[Path] = None,
    candidate_manifest_path: Optional[Path] = None,
    version: Optional[str] = None,
    source_sha: Optional[str] = None,
    package_sha256: Optional[str] = None,
    target: str = DEFAULT_LINUX_TARGET,
) -> Tuple[Dict[str, str], List[Dict[str, Any]]]:
    """Load and cross-check expected frozen candidate identity from manifests and CLI flags."""
    if target not in LINUX_TARGETS:
        raise ValueError(f"unsupported Linux target {target!r}; expected one of: {', '.join(LINUX_TARGETS)}")

    expected: Dict[str, str] = {}
    findings: List[Dict[str, Any]] = []

    if inputs_path is not None:
        raw, _, read_err = _read_regular_bytes(inputs_path)
        if read_err is not None or raw is None:
            findings.append(_finding("INVALID_CANDIDATE_INPUT", f"inputs.json: {read_err}"))
        else:
            doc, parse_err = _parse_unique_json_object(raw, "inputs.json")
            if parse_err is not None or doc is None:
                findings.append(_finding("INVALID_CANDIDATE_INPUT", parse_err or "invalid inputs.json"))
            else:
                if "schema" in doc and not (_is_strict_int(doc["schema"]) and doc["schema"] == 1):
                    findings.append(
                        _finding("INVALID_CANDIDATE_INPUT", f"inputs.json unsupported schema: {doc['schema']!r}")
                    )
                in_ver = doc.get("version")
                in_sha = doc.get("source_sha")
                if not isinstance(in_ver, str) or not VERSION_RE.fullmatch(in_ver):
                    findings.append(_finding("INVALID_CANDIDATE_INPUT", f"inputs.json invalid version: {in_ver!r}"))
                else:
                    _merge_candidate_field(expected, "version", in_ver, "inputs.json", findings)
                if not isinstance(in_sha, str) or not HEX40.fullmatch(in_sha):
                    findings.append(_finding("INVALID_CANDIDATE_INPUT", f"inputs.json invalid source_sha: {in_sha!r}"))
                else:
                    _merge_candidate_field(expected, "source_sha", in_sha, "inputs.json", findings)

    if linux_manifest_path is not None:
        raw, _, read_err = _read_regular_bytes(linux_manifest_path)
        if read_err is not None or raw is None:
            findings.append(_finding("INVALID_CANDIDATE_INPUT", f"linux-manifest.json: {read_err}"))
        else:
            doc, parse_err = _parse_unique_json_object(raw, "linux-manifest.json")
            if parse_err is not None or doc is None:
                findings.append(_finding("INVALID_CANDIDATE_INPUT", parse_err or "invalid linux-manifest.json"))
            else:
                if not (_is_strict_int(doc.get("schema")) and doc["schema"] == 1) or doc.get("stage") not in (
                    "linux",
                    "complete",
                ):
                    findings.append(
                        _finding("INVALID_CANDIDATE_INPUT", "linux-manifest.json has invalid schema or stage")
                    )
                summary = doc.get("summary")
                if isinstance(summary, dict):
                    sum_ver = summary.get("version")
                    sum_sha = summary.get("product_commit")
                    if isinstance(sum_ver, str) and VERSION_RE.fullmatch(sum_ver):
                        _merge_candidate_field(expected, "version", sum_ver, "linux-manifest.json", findings)
                    elif sum_ver is not None:
                        findings.append(
                            _finding("INVALID_CANDIDATE_INPUT", f"linux-manifest.json invalid summary.version: {sum_ver!r}")
                        )
                    if isinstance(sum_sha, str) and HEX40.fullmatch(sum_sha):
                        _merge_candidate_field(expected, "source_sha", sum_sha, "linux-manifest.json", findings)
                    elif sum_sha is not None:
                        findings.append(
                            _finding(
                                "INVALID_CANDIDATE_INPUT",
                                f"linux-manifest.json invalid summary.product_commit: {sum_sha!r}",
                            )
                        )
                files = doc.get("files")
                if not isinstance(files, list):
                    findings.append(_finding("INVALID_CANDIDATE_INPUT", "linux-manifest.json missing files list"))
                else:
                    archive_pattern = re.compile(rf"rustfs-{re.escape(target)}-v(.+)\.zip\Z")
                    matches: List[Tuple[str, Dict[str, Any]]] = []
                    for item in files:
                        if not isinstance(item, dict):
                            continue
                        name = item.get("name")
                        if isinstance(name, str):
                            m = archive_pattern.fullmatch(name)
                            if m is not None:
                                matches.append((m.group(1), item))
                    if len(matches) != 1:
                        findings.append(
                            _finding(
                                "INVALID_CANDIDATE_INPUT",
                                f"linux-manifest.json must contain exactly one archive for {target} (found {len(matches)})",
                            )
                        )
                    else:
                        file_ver, item = matches[0]
                        file_sha = item.get("sha256")
                        if VERSION_RE.fullmatch(file_ver):
                            _merge_candidate_field(expected, "version", file_ver, "linux-manifest.json(files)", findings)
                        else:
                            findings.append(
                                _finding(
                                    "INVALID_CANDIDATE_INPUT",
                                    f"linux-manifest.json archive has invalid version: {file_ver!r}",
                                )
                            )
                        if not isinstance(file_sha, str) or not HEX64.fullmatch(file_sha):
                            findings.append(
                                _finding(
                                    "INVALID_CANDIDATE_INPUT",
                                    f"linux-manifest.json archive for {target} has invalid sha256: {file_sha!r}",
                                )
                            )
                        else:
                            _merge_candidate_field(expected, "package_sha256", file_sha, "linux-manifest.json", findings)

    if candidate_manifest_path is not None:
        raw, _, read_err = _read_regular_bytes(candidate_manifest_path)
        if read_err is not None or raw is None:
            findings.append(_finding("INVALID_CANDIDATE_INPUT", f"candidate manifest: {read_err}"))
        else:
            doc, parse_err = _parse_unique_json_object(raw, "candidate manifest")
            if parse_err is not None or doc is None:
                findings.append(_finding("INVALID_CANDIDATE_INPUT", parse_err or "invalid candidate manifest"))
            else:
                cm_ver = doc.get("version")
                if cm_ver is not None:
                    if not isinstance(cm_ver, str) or not VERSION_RE.fullmatch(cm_ver):
                        findings.append(_finding("INVALID_CANDIDATE_INPUT", f"candidate manifest invalid version: {cm_ver!r}"))
                    else:
                        _merge_candidate_field(expected, "version", cm_ver, "candidate manifest", findings)
                cm_sha = doc.get("source_sha") if "source_sha" in doc else doc.get("product_commit")
                if not isinstance(cm_sha, str) or not HEX40.fullmatch(cm_sha):
                    findings.append(
                        _finding("INVALID_CANDIDATE_INPUT", f"candidate manifest missing valid 40-hex source_sha: {cm_sha!r}")
                    )
                else:
                    _merge_candidate_field(expected, "source_sha", cm_sha, "candidate manifest", findings)
                cm_pkg = doc.get("package_sha256")
                if cm_pkg is not None:
                    if not isinstance(cm_pkg, str) or not HEX64.fullmatch(cm_pkg):
                        findings.append(
                            _finding(
                                "INVALID_CANDIDATE_INPUT",
                                f"candidate manifest invalid 64-hex package_sha256: {cm_pkg!r}",
                            )
                        )
                    else:
                        _merge_candidate_field(expected, "package_sha256", cm_pkg, "candidate manifest", findings)
                elif isinstance(doc.get("deliverables"), list):
                    archive_pattern = re.compile(rf"rustfs-{re.escape(target)}-v(.+)\.zip\Z")
                    matches = []
                    for item in doc["deliverables"]:
                        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                            continue
                        m = archive_pattern.fullmatch(item["name"])
                        if m is not None:
                            matches.append((m.group(1), item))
                    if len(matches) != 1 or not isinstance(matches[0][1].get("sha256"), str) or not HEX64.fullmatch(
                        matches[0][1]["sha256"]
                    ):
                        findings.append(
                            _finding(
                                "INVALID_CANDIDATE_INPUT",
                                f"candidate manifest deliverables missing unambiguous 64-hex archive for {target}",
                            )
                        )
                    else:
                        deliv_ver, deliv_item = matches[0]
                        if VERSION_RE.fullmatch(deliv_ver):
                            _merge_candidate_field(expected, "version", deliv_ver, "candidate manifest(deliverables)", findings)
                        _merge_candidate_field(
                            expected, "package_sha256", deliv_item["sha256"], "candidate manifest", findings
                        )
                else:
                    findings.append(
                        _finding("INVALID_CANDIDATE_INPUT", "candidate manifest missing package_sha256 or deliverables")
                    )

    if version is not None:
        if not isinstance(version, str) or not VERSION_RE.fullmatch(version):
            findings.append(_finding("INVALID_CANDIDATE_INPUT", f"--version is invalid: {version!r}"))
        else:
            _merge_candidate_field(expected, "version", version, "--version", findings)

    if source_sha is not None:
        if not isinstance(source_sha, str) or not HEX40.fullmatch(source_sha):
            findings.append(_finding("INVALID_CANDIDATE_INPUT", f"--source-sha must be 40 lowercase hex chars: {source_sha!r}"))
        else:
            _merge_candidate_field(expected, "source_sha", source_sha, "--source-sha", findings)

    if package_sha256 is not None:
        if not isinstance(package_sha256, str) or not HEX64.fullmatch(package_sha256):
            findings.append(
                _finding("INVALID_CANDIDATE_INPUT", f"--package-sha256 must be 64 lowercase hex chars: {package_sha256!r}")
            )
        else:
            _merge_candidate_field(expected, "package_sha256", package_sha256, "--package-sha256", findings)

    return expected, findings


def verify_verdict(
    verdict_path: Path,
    *,
    expected_sha256: Optional[str] = None,
    profile: str = "rc-full",
    require_gates: Sequence[str] = (),
    inputs_path: Optional[Path] = None,
    linux_manifest_path: Optional[Path] = None,
    candidate_manifest_path: Optional[Path] = None,
    version: Optional[str] = None,
    source_sha: Optional[str] = None,
    package_sha256: Optional[str] = None,
    target: str = DEFAULT_LINUX_TARGET,
    max_age_hours: float = DEFAULT_MAX_AGE_HOURS,
    require_provenance: Optional[bool] = None,
    now_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Verify release-cert-verdict.json in strict fail-closed mode and return a structured receipt."""
    if _is_strict_bool(max_age_hours) or not isinstance(max_age_hours, (int, float)) or not math.isfinite(
        max_age_hours
    ) or max_age_hours <= 0:
        raise ValueError(f"max_age_hours must be a finite number > 0, got {max_age_hours!r}")

    required_gates = resolve_required_gates(profile, require_gates)
    ref_now = now_utc.astimezone(UTC) if now_utc is not None else datetime.now(UTC)

    candidate_supplied = any(
        item is not None
        for item in (inputs_path, linux_manifest_path, candidate_manifest_path, version, source_sha, package_sha256)
    )
    enforce_provenance = candidate_supplied if require_provenance is None else bool(require_provenance)

    expected_candidate, findings = resolve_expected_candidate(
        inputs_path=inputs_path,
        linux_manifest_path=linux_manifest_path,
        candidate_manifest_path=candidate_manifest_path,
        version=version,
        source_sha=source_sha,
        package_sha256=package_sha256,
        target=target,
    )

    verdict_path = Path(verdict_path)
    raw_bytes, actual_sha256, read_err = _read_regular_bytes(verdict_path)

    if expected_sha256 is not None:
        if not isinstance(expected_sha256, str) or not HEX64.fullmatch(expected_sha256):
            findings.append(
                _finding(
                    "VERDICT_DIGEST_MISMATCH",
                    f"expected verdict sha256 pin must be 64 lowercase hex chars: {expected_sha256!r}",
                )
            )
        elif actual_sha256 is not None and not hmac.compare_digest(actual_sha256, expected_sha256):
            findings.append(
                _finding(
                    "VERDICT_DIGEST_MISMATCH",
                    f"verdict file digest {actual_sha256} does not match pinned {expected_sha256}",
                )
            )

    verdict_generated_at: Optional[str] = None
    verdict_age_hours: Optional[float] = None
    gate_checks: Dict[str, Dict[str, Any]] = {}

    def _build_receipt() -> Dict[str, Any]:
        verified = len(findings) == 0
        return {
            "schema_version": SCHEMA_VERSION,
            "verified": verified,
            "status": "PASS" if verified else "FAIL",
            "verified_at_utc": ref_now.isoformat(),
            "verdict_path": str(verdict_path),
            "verdict_sha256": actual_sha256,
            "expected_sha256": expected_sha256,
            "profile": profile,
            "required_gates": required_gates,
            "max_age_hours": float(max_age_hours),
            "require_provenance": enforce_provenance,
            "expected_candidate": expected_candidate or None,
            "verdict_generated_at_utc": verdict_generated_at,
            "verdict_age_hours": verdict_age_hours,
            "gate_checks": gate_checks,
            "findings": findings,
        }

    if read_err is not None or raw_bytes is None:
        findings.append(_finding("VERDICT_MISSING", read_err or f"cannot read verdict: {verdict_path}"))
        return _build_receipt()

    doc, parse_err = _parse_unique_json_object(raw_bytes, "release-cert-verdict.json")
    if parse_err is not None or doc is None:
        findings.append(_finding("MALFORMED_VERDICT", parse_err or "malformed verdict JSON"))
        return _build_receipt()

    # 1. Strict schema_version == 1 check (reject bool True == 1).
    schema_ver = doc.get("schema_version")
    if not (_is_strict_int(schema_ver) and schema_ver == SCHEMA_VERSION):
        findings.append(
            _finding(
                "MALFORMED_VERDICT",
                f"unsupported schema_version: {schema_ver!r} (expected integer {SCHEMA_VERSION})",
            )
        )

    # 2. Top-level dry-run and overall status checks.
    top_status = doc.get("status")
    if not isinstance(top_status, str):
        findings.append(_finding("MALFORMED_VERDICT", f"top-level status must be a string, got {type(top_status).__name__}"))
    elif top_status == "DRY_RUN":
        findings.append(_finding("DRY_RUN_NOT_CERTIFIED", "top-level status is DRY_RUN; dry-run output cannot certify"))
    elif top_status != "PASS":
        findings.append(_finding("VERDICT_STATUS_NOT_PASS", f"top-level status is {top_status!r} (expected 'PASS')"))

    if "verdict" in doc:
        top_verdict = doc["verdict"]
        if not isinstance(top_verdict, str):
            findings.append(
                _finding("MALFORMED_VERDICT", f"top-level verdict must be a string, got {type(top_verdict).__name__}")
            )
        elif top_verdict == "DRY_RUN":
            findings.append(_finding("DRY_RUN_NOT_CERTIFIED", "top-level verdict is DRY_RUN"))
        elif top_verdict != "PASS":
            findings.append(_finding("VERDICT_STATUS_NOT_PASS", f"top-level verdict is {top_verdict!r} (expected 'PASS')"))

    if "overall_passed" in doc:
        overall_passed = doc["overall_passed"]
        if not _is_strict_bool(overall_passed):
            findings.append(
                _finding(
                    "MALFORMED_VERDICT",
                    f"top-level overall_passed must be a boolean, got {type(overall_passed).__name__}",
                )
            )
        elif overall_passed is not True:
            findings.append(_finding("VERDICT_STATUS_NOT_PASS", "top-level overall_passed is false"))

    if "dry_run" in doc:
        top_dry_run = doc["dry_run"]
        if not _is_strict_bool(top_dry_run):
            findings.append(
                _finding("MALFORMED_VERDICT", f"top-level dry_run must be a boolean, got {type(top_dry_run).__name__}")
            )
        elif top_dry_run is True:
            findings.append(_finding("DRY_RUN_NOT_CERTIFIED", "top-level dry_run is true"))

    if isinstance(doc.get("mode"), str) and doc["mode"].strip().lower() == "dry-run":
        findings.append(_finding("DRY_RUN_NOT_CERTIFIED", "top-level mode is 'dry-run'"))

    if "failure_reasons" in doc:
        top_failures = doc["failure_reasons"]
        if not isinstance(top_failures, list):
            findings.append(
                _finding(
                    "MALFORMED_VERDICT",
                    f"top-level failure_reasons must be a list, got {type(top_failures).__name__}",
                )
            )
        elif len(top_failures) > 0:
            findings.append(
                _finding(
                    "VERDICT_HAS_FAILURES",
                    f"top-level failure_reasons is non-empty ({len(top_failures)} item(s))",
                )
            )

    if "summary" in doc:
        summary = doc["summary"]
        if not isinstance(summary, dict):
            findings.append(_finding("MALFORMED_VERDICT", "top-level summary must be a JSON object"))
        else:
            for counter in ("failure_count", "required_failed", "required_missing"):
                if counter in summary:
                    val = summary[counter]
                    if not _is_strict_int(val):
                        findings.append(
                            _finding("MALFORMED_VERDICT", f"summary.{counter} must be an integer, got {val!r}")
                        )
                    elif val != 0:
                        findings.append(
                            _finding("VERDICT_HAS_FAILURES", f"summary.{counter} must be 0, got {val}")
                        )

    # 3. Strict UTC timestamp and freshness verification.
    verdict_generated_at, verdict_age_hours, ts_findings = _check_timestamp_freshness(
        doc.get("generated_at_utc"),
        now_utc=ref_now,
        max_age_hours=float(max_age_hours),
        label="top-level generated_at_utc",
    )
    findings.extend(ts_findings)

    # 4. Candidate provenance verification.
    verdict_candidate = doc.get("candidate")
    if expected_candidate or enforce_provenance:
        if not isinstance(verdict_candidate, dict):
            findings.append(
                _finding("PROVENANCE_MISSING", "verdict is missing top-level candidate provenance object")
            )
        else:
            # Always validate source_sha and package_sha256 format when present or required.
            v_sha = verdict_candidate.get("source_sha")
            v_pkg = verdict_candidate.get("package_sha256")
            v_ver = verdict_candidate.get("version")

            if "source_sha" in expected_candidate or enforce_provenance:
                if not isinstance(v_sha, str) or not v_sha:
                    findings.append(_finding("PROVENANCE_MISSING", "verdict candidate.source_sha is missing"))
                elif not HEX40.fullmatch(v_sha):
                    findings.append(
                        _finding("PROVENANCE_MISMATCH", f"verdict candidate.source_sha is not 40 lowercase hex: {v_sha!r}")
                    )
                elif "source_sha" in expected_candidate and v_sha != expected_candidate["source_sha"]:
                    findings.append(
                        _finding(
                            "PROVENANCE_MISMATCH",
                            f"candidate.source_sha mismatch: verdict={v_sha} != expected={expected_candidate['source_sha']}",
                        )
                    )

            if "package_sha256" in expected_candidate or enforce_provenance:
                if not isinstance(v_pkg, str) or not v_pkg:
                    findings.append(_finding("PROVENANCE_MISSING", "verdict candidate.package_sha256 is missing"))
                elif not HEX64.fullmatch(v_pkg):
                    findings.append(
                        _finding(
                            "PROVENANCE_MISMATCH",
                            f"verdict candidate.package_sha256 is not 64 lowercase hex: {v_pkg!r}",
                        )
                    )
                elif "package_sha256" in expected_candidate and v_pkg != expected_candidate["package_sha256"]:
                    findings.append(
                        _finding(
                            "PROVENANCE_MISMATCH",
                            f"candidate.package_sha256 mismatch: verdict={v_pkg} != expected={expected_candidate['package_sha256']}",
                        )
                    )

            if "version" in expected_candidate:
                if not isinstance(v_ver, str) or not v_ver:
                    findings.append(_finding("PROVENANCE_MISSING", "verdict candidate.version is missing"))
                elif v_ver != expected_candidate["version"]:
                    findings.append(
                        _finding(
                            "PROVENANCE_MISMATCH",
                            f"candidate.version mismatch: verdict={v_ver!r} != expected={expected_candidate['version']!r}",
                        )
                    )
            elif v_ver is not None and (not isinstance(v_ver, str) or not VERSION_RE.fullmatch(v_ver)):
                findings.append(_finding("PROVENANCE_MISMATCH", f"verdict candidate.version is invalid: {v_ver!r}"))

    # 5. Per-gate completeness and fail-closed verification.
    gates = doc.get("gates")
    if not isinstance(gates, dict):
        findings.append(_finding("MALFORMED_VERDICT", "verdict must contain a 'gates' object"))
        return _build_receipt()

    # Reject any non-required gate that is malformed or explicitly recorded a failing, inconclusive, or dry-run outcome.
    required_set = set(required_gates)
    for extra_gid, extra_gate in gates.items():
        if extra_gid in required_set:
            continue
        if not isinstance(extra_gate, dict):
            findings.append(
                _finding(
                    "MALFORMED_VERDICT",
                    f"gate {extra_gid} entry must be a JSON object, got {type(extra_gate).__name__}",
                    gate_id=extra_gid,
                )
            )
            continue
        extra_status = extra_gate.get("status")
        if extra_gate.get("dry_run") is True or extra_status == "DRY_RUN":
            findings.append(
                _finding(
                    "DRY_RUN_NOT_CERTIFIED",
                    f"non-required gate {extra_gid} recorded dry-run output",
                    gate_id=extra_gid,
                )
            )
        elif extra_status not in ("PASS", "NOT_REQUIRED", "MISSING"):
            findings.append(
                _finding(
                    "GATE_NOT_PASS",
                    f"non-required gate {extra_gid} recorded non-pass status {extra_status!r}",
                    gate_id=extra_gid,
                )
            )
        elif extra_status == "PASS" and extra_gate.get("passed") is False:
            findings.append(
                _finding(
                    "GATE_NOT_PASS",
                    f"non-required gate {extra_gid} has status PASS but passed=false",
                    gate_id=extra_gid,
                )
            )
        extra_reasons = extra_gate.get("failure_reasons")
        if isinstance(extra_reasons, list) and len(extra_reasons) > 0:
            findings.append(
                _finding(
                    "GATE_HAS_FAILURES",
                    f"non-required gate {extra_gid} has {len(extra_reasons)} failure reason(s)",
                    gate_id=extra_gid,
                )
            )

    # Effective provenance pins for per-gate consistency checks (external expectations
    # take precedence; when require_provenance is enabled without external pins, still
    # enforce consistency against top-level verdict.candidate).
    effective_candidate: Dict[str, str] = dict(expected_candidate)
    if enforce_provenance and isinstance(verdict_candidate, dict):
        for key, pat in (("source_sha", HEX40), ("package_sha256", HEX64)):
            if key not in effective_candidate:
                val = verdict_candidate.get(key)
                if isinstance(val, str) and pat.fullmatch(val):
                    effective_candidate[key] = val
        if "version" not in effective_candidate:
            val = verdict_candidate.get("version")
            if isinstance(val, str) and VERSION_RE.fullmatch(val):
                effective_candidate["version"] = val

    for gid in required_gates:
        gate = gates.get(gid)
        g_findings: List[Dict[str, Any]] = []
        if not isinstance(gate, dict):
            g_findings.append(
                _finding("MISSING_REQUIRED_GATE", f"required gate {gid} is missing from verdict.gates", gate_id=gid)
            )
            gate_checks[gid] = {
                "ok": False,
                "status": None,
                "passed": False,
                "provenance_status": None,
                "age_hours": None,
                "findings": g_findings,
            }
            findings.extend(g_findings)
            continue

        declared_gid = gate.get("gate_id")
        if declared_gid is not None and declared_gid != gid:
            g_findings.append(
                _finding(
                    "MALFORMED_GATE",
                    f"gate entry key {gid!r} does not match gate.gate_id {declared_gid!r}",
                    gate_id=gid,
                )
            )

        if "dry_run" in gate:
            g_dry = gate["dry_run"]
            if not _is_strict_bool(g_dry):
                g_findings.append(
                    _finding("MALFORMED_GATE", f"gate {gid} dry_run must be a boolean, got {g_dry!r}", gate_id=gid)
                )
            elif g_dry is True:
                g_findings.append(
                    _finding("DRY_RUN_NOT_CERTIFIED", f"gate {gid} has dry_run=true", gate_id=gid)
                )

        g_status = gate.get("status")
        if not isinstance(g_status, str):
            g_findings.append(
                _finding("MALFORMED_GATE", f"gate {gid} status must be a string, got {g_status!r}", gate_id=gid)
            )
        elif g_status == "DRY_RUN":
            g_findings.append(_finding("DRY_RUN_NOT_CERTIFIED", f"gate {gid} status is DRY_RUN", gate_id=gid))
        elif g_status != "PASS":
            g_findings.append(
                _finding("GATE_NOT_PASS", f"gate {gid} status is {g_status!r} (expected 'PASS')", gate_id=gid)
            )

        g_passed = gate.get("passed")
        if not _is_strict_bool(g_passed):
            g_findings.append(
                _finding("MALFORMED_GATE", f"gate {gid} passed must be a boolean, got {g_passed!r}", gate_id=gid)
            )
        elif g_passed is not True:
            g_findings.append(_finding("GATE_NOT_PASS", f"gate {gid} passed is false", gate_id=gid))

        if "failure_reasons" in gate:
            g_reasons = gate["failure_reasons"]
            if not isinstance(g_reasons, list):
                g_findings.append(
                    _finding("MALFORMED_GATE", f"gate {gid} failure_reasons must be a list", gate_id=gid)
                )
            elif len(g_reasons) > 0:
                g_findings.append(
                    _finding(
                        "GATE_HAS_FAILURES",
                        f"gate {gid} has {len(g_reasons)} failure reason(s): {g_reasons[0]!r}",
                        gate_id=gid,
                    )
                )

        _, g_age_hours, g_ts_findings = _check_timestamp_freshness(
            gate.get("generated_at_utc"),
            now_utc=ref_now,
            max_age_hours=float(max_age_hours),
            label=f"gate {gid} generated_at_utc",
            gate_id=gid,
        )
        g_findings.extend(g_ts_findings)

        g_prov_status = gate.get("provenance_status")
        if g_prov_status in ("MISMATCH", "CONFLICT"):
            g_findings.append(
                _finding(
                    "PROVENANCE_MISMATCH",
                    f"gate {gid} provenance_status is {g_prov_status!r}",
                    gate_id=gid,
                )
            )
        elif enforce_provenance:
            if g_prov_status != "VERIFIED":
                g_findings.append(
                    _finding(
                        "PROVENANCE_MISSING",
                        f"gate {gid} provenance_status is {g_prov_status!r} (expected 'VERIFIED')",
                        gate_id=gid,
                    )
                )

        rec = gate.get("recorded_candidate")
        if effective_candidate:
            if rec is None:
                if enforce_provenance:
                    g_findings.append(
                        _finding(
                            "PROVENANCE_MISSING",
                            f"gate {gid} missing recorded_candidate provenance",
                            gate_id=gid,
                        )
                    )
            elif not isinstance(rec, dict):
                g_findings.append(
                    _finding("MALFORMED_GATE", f"gate {gid} recorded_candidate must be an object", gate_id=gid)
                )
            else:
                rec_sha = rec.get("source_sha")
                rec_pkg = rec.get("package_sha256")
                rec_ver = rec.get("version")
                if "source_sha" in effective_candidate:
                    if rec_sha is None:
                        if enforce_provenance:
                            g_findings.append(
                                _finding(
                                    "PROVENANCE_MISSING",
                                    f"gate {gid} recorded_candidate missing source_sha",
                                    gate_id=gid,
                                )
                            )
                    elif not isinstance(rec_sha, str) or rec_sha != effective_candidate["source_sha"]:
                        g_findings.append(
                            _finding(
                                "PROVENANCE_MISMATCH",
                                f"gate {gid} recorded_candidate.source_sha mismatch: {rec_sha!r} != {effective_candidate['source_sha']!r}",
                                gate_id=gid,
                            )
                        )
                if "package_sha256" in effective_candidate:
                    if rec_pkg is None:
                        if enforce_provenance:
                            g_findings.append(
                                _finding(
                                    "PROVENANCE_MISSING",
                                    f"gate {gid} recorded_candidate missing package_sha256",
                                    gate_id=gid,
                                )
                            )
                    elif not isinstance(rec_pkg, str) or rec_pkg != effective_candidate["package_sha256"]:
                        g_findings.append(
                            _finding(
                                "PROVENANCE_MISMATCH",
                                f"gate {gid} recorded_candidate.package_sha256 mismatch: {rec_pkg!r} != {effective_candidate['package_sha256']!r}",
                                gate_id=gid,
                            )
                        )
                if "version" in effective_candidate and rec_ver is not None:
                    if not isinstance(rec_ver, str) or rec_ver != effective_candidate["version"]:
                        g_findings.append(
                            _finding(
                                "PROVENANCE_MISMATCH",
                                f"gate {gid} recorded_candidate.version mismatch: {rec_ver!r} != {effective_candidate['version']!r}",
                                gate_id=gid,
                            )
                        )

        gate_checks[gid] = {
            "ok": len(g_findings) == 0,
            "status": g_status if isinstance(g_status, str) else None,
            "passed": g_passed is True,
            "provenance_status": g_prov_status if isinstance(g_prov_status, str) else None,
            "age_hours": g_age_hours,
            "findings": g_findings,
        }
        findings.extend(g_findings)

    return _build_receipt()


def write_receipt(path: Path, receipt: Dict[str, Any]) -> None:
    """Write the JSON verification receipt, refusing symlinks."""
    path = Path(path)
    if path.is_symlink():
        raise ValueError(f"refusing to write receipt through symlink: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(receipt, indent=2, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verdict", type=Path, required=True, help="Path to release-cert-verdict.json")
    parser.add_argument("--sha256", dest="expected_sha256", help="Expected 64-hex SHA-256 digest of the verdict file")
    parser.add_argument(
        "--profile",
        choices=tuple(PROFILES.keys()),
        default="rc-full",
        help="Required gate profile (default: rc-full)",
    )
    parser.add_argument(
        "--require-gate",
        action="append",
        default=[],
        help="Additional required gate IDs (comma-separated, repeatable)",
    )
    parser.add_argument("--inputs", type=Path, help="Frozen candidate inputs.json")
    parser.add_argument("--linux-manifest", type=Path, help="Sealed linux-manifest.json")
    parser.add_argument("--candidate-manifest", type=Path, help="Candidate manifest JSON (candidate-manifest.json or candidate.json)")
    parser.add_argument("--version", help="Expected release version")
    parser.add_argument("--source-sha", help="Expected 40-hex Git commit SHA")
    parser.add_argument("--package-sha256", help="Expected 64-hex Linux package archive SHA-256")
    parser.add_argument(
        "--target",
        choices=LINUX_TARGETS,
        default=DEFAULT_LINUX_TARGET,
        help=f"Linux target archive matched in linux-manifest.json (default: {DEFAULT_LINUX_TARGET})",
    )
    parser.add_argument(
        "--max-age-hours",
        type=float,
        default=DEFAULT_MAX_AGE_HOURS,
        help=f"Maximum allowed verdict/gate age in hours (default: {DEFAULT_MAX_AGE_HOURS})",
    )
    parser.add_argument(
        "--require-provenance",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Require provenance_status=='VERIFIED' on every required gate (default: true when candidate inputs are supplied)",
    )
    parser.add_argument("--receipt", type=Path, help="Path to write JSON verification receipt")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        receipt = verify_verdict(
            args.verdict,
            expected_sha256=args.expected_sha256,
            profile=args.profile,
            require_gates=args.require_gate,
            inputs_path=args.inputs,
            linux_manifest_path=args.linux_manifest,
            candidate_manifest_path=args.candidate_manifest,
            version=args.version,
            source_sha=args.source_sha,
            package_sha256=args.package_sha256,
            target=args.target,
            max_age_hours=args.max_age_hours,
            require_provenance=args.require_provenance,
        )
        if args.receipt is not None:
            write_receipt(args.receipt, receipt)
    except (ValueError, OSError) as exc:
        print(f"certification verification error: {exc}", file=sys.stderr)
        return 2

    if receipt["verified"]:
        print(
            f"PASS: verified {args.verdict} (profile={receipt['profile']}, "
            f"gates={len(receipt['required_gates'])}, sha256={receipt['verdict_sha256']})"
        )
        return 0

    for item in receipt["findings"]:
        gate_prefix = f"[{item['gate_id']}] " if "gate_id" in item else ""
        print(f"FAIL: {item['code']}: {gate_prefix}{item['message']}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
