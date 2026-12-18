#!/usr/bin/env python3
"""Resolve the pinned RustFS candidate URL and SHA-256 for the nightly Jepsen workflow."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
from typing import Any, Callable, Mapping
from urllib.parse import urlsplit

from resolve_functional_candidate import require, resolve as resolve_candidate_run, sha

VALID_KINDS = ("deb", "binary")


def resolve_inputs(
    env: Mapping[str, str],
    *,
    event_loader: Callable[[str], dict[str, Any]] | None = None,
    run_resolver: Callable[[int, int], dict[str, Any]] = resolve_candidate_run,
) -> dict[str, str]:
    event_name = env.get("GITHUB_EVENT_NAME", "")
    candidate_url = env.get("INPUT_CANDIDATE_URL") or ""
    candidate_sha256 = (env.get("INPUT_CANDIDATE_SHA256") or "").strip()
    candidate_kind = (env.get("INPUT_CANDIDATE_KIND") or "deb").strip()

    if event_name == "workflow_dispatch" and candidate_url:
        require(
            all(char.isprintable() and not char.isspace() for char in candidate_url),
            "candidate_url must not contain whitespace or control characters",
        )
        parsed_url = urlsplit(candidate_url)
        require(
            parsed_url.scheme == "https" and parsed_url.hostname and parsed_url.username is None,
            "candidate_url must be an https:// URL with a host and no user information",
        )
        require(sha(candidate_sha256, 64), "candidate_sha256 must be a lowercase 64-char hex SHA-256")
        require(candidate_kind in VALID_KINDS, f"candidate_kind must be one of {VALID_KINDS}")
        return {
            "candidate_url": candidate_url,
            "candidate_sha256": candidate_sha256,
            "candidate_kind": candidate_kind,
            "source_sha": "",
        }

    if event_name == "workflow_run":
        event_path = env.get("GITHUB_EVENT_PATH", "")
        require(bool(event_path), "GITHUB_EVENT_PATH is required for workflow_run")
        loader = event_loader or (lambda path: json.loads(Path(path).read_text(encoding="utf-8")))
        event = loader(event_path)
        build = event.get("workflow_run") or {}
        require(build.get("event") == "schedule", "automatic Jepsen run requires a scheduled Nightly GNU Build")
        require(build.get("conclusion") == "success", "Nightly GNU Build did not succeed")
        run_id = build.get("id")
        attempt = build.get("run_attempt")
        require(type(run_id) is int and type(attempt) is int, "workflow_run id and run_attempt must be integers")
    else:
        raw_run_id = (env.get("INPUT_BUILD_RUN_ID") or "").strip()
        raw_attempt = (env.get("INPUT_BUILD_RUN_ATTEMPT") or "1").strip()
        require(
            bool(re.fullmatch(r"[1-9][0-9]*", raw_run_id)) and bool(re.fullmatch(r"[1-9][0-9]*", raw_attempt)),
            "workflow_dispatch requires either candidate_url+candidate_sha256 or a positive integer build_run_id",
        )
        run_id = int(raw_run_id)
        attempt = int(raw_attempt)

    resolved = run_resolver(run_id, attempt)
    manifest = resolved["manifest"]
    return {
        "candidate_url": manifest["package_url"],
        "candidate_sha256": manifest["package_sha256"],
        "candidate_kind": "deb",
        "source_sha": manifest["source_sha"],
    }


def main() -> int:
    outputs = resolve_inputs(os.environ)
    output_path = os.environ["GITHUB_OUTPUT"]
    with open(output_path, "a", encoding="utf-8") as fh:
        for key, value in outputs.items():
            fh.write(f"{key}={value}\n")
    print(json.dumps(outputs, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
