#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Suggest intermediate checks for two commits. Never dispatch CI or certify a release."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

# Load the planner beside this trusted skill, never from the candidate being compared.
sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "scripts"))
import ci_gate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", help="Last verified commit for the affected checks, full SHA")
    parser.add_argument("head", help="Intermediate commit, full SHA")
    args = parser.parse_args()
    if not all(ci_gate.SHA.fullmatch(value) for value in (args.base, args.head)):
        parser.error("Supply two full commit SHAs")

    os.environ["GIT_NO_LAZY_FETCH"] = "1"
    try:
        root = Path(ci_gate.git(Path.cwd(), "rev-parse", "--show-toplevel").strip())
        if any(ci_gate.git(root, "cat-file", "-t", sha).strip() != "commit" for sha in (args.base, args.head)):
            parser.error("Both SHAs must identify commits")
        # Only the PR selector computes change impact. Manual release CI stays full.
        plan = ci_gate.select_plan("pull_request", args.base, args.head, "", root)
        diff = ci_gate.git(root, "diff", "--no-ext-diff", "--no-textconv", "--no-renames",
                           "--name-only", "-z", args.base, args.head, "--")
    except (OSError, subprocess.CalledProcessError, KeyError, TypeError, ValueError):
        parser.error("Cannot resolve both input trees. Review the scope before narrowing checks.")

    paths = diff.rstrip("\0").split("\0") if diff else []
    # The workspace list deliberately excludes the E2E crate, including on mixed changes.
    e2e_changed = any(p.startswith("crates/e2e_test/") or p in ci_gate.E2E_SELECTION_FILES for p in paths)
    scope = "review"
    if paths and not plan["full_validation"]:
        if plan["mode"] == "docs" and all(ci_gate.documentation_path(path) for path in paths):
            scope = "docs"
        elif plan["mode"] == "e2e":
            scope = "e2e"
        elif plan["mode"] == "full":
            scope = "packages"
    print(json.dumps({"base": args.base, "head": args.head, "scope": scope, "paths": paths,
                      "packages": plan["packages"], "e2e_changed": e2e_changed, "reasons": plan["reasons"]}))


if __name__ == "__main__":
    main()
