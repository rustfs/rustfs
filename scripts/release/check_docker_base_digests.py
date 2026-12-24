#!/usr/bin/env python3
"""Reject Dockerfile FROM instructions whose external image is not digest-pinned."""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path

FROM_RE = re.compile(r"^\s*FROM\s+(?P<rest>.+?)\s*$", re.IGNORECASE)
ARG_RE = re.compile(r"^\s*ARG\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)(?:=(?P<value>\S*))?\s*$", re.IGNORECASE)
VARIABLE_RE = re.compile(r"\$\{(?P<braced>[A-Za-z_][A-Za-z0-9_]*)\}|\$(?P<bare>[A-Za-z_][A-Za-z0-9_]*)")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


@dataclass(frozen=True)
class Violation:
    path: Path
    line: int
    image: str
    reason: str


def _expand_args(token: str, args: dict[str, str]) -> str:
    def replace(match: re.Match[str]) -> str:
        name = match.group("braced") or match.group("bare")
        return args.get(name, match.group(0))

    return VARIABLE_RE.sub(replace, token)


def check_dockerfile(path: Path) -> list[Violation]:
    violations: list[Violation] = []
    stages: set[str] = set()
    args: dict[str, str] = {}
    seen_from = False

    for number, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not seen_from:
            arg_match = ARG_RE.match(raw_line)
            if arg_match:
                value = arg_match.group("value")
                if value:
                    args[arg_match.group("name")] = value.strip("\"'")
                continue
        from_match = FROM_RE.match(raw_line)
        if not from_match:
            continue
        seen_from = True
        tokens = from_match.group("rest").split()
        index = 0
        while index < len(tokens) and tokens[index].startswith("--"):
            index += 1
        if index >= len(tokens):
            violations.append(Violation(path, number, "", "FROM has no image"))
            continue
        raw_image = tokens[index]
        stage_name = None
        if index + 2 < len(tokens) and tokens[index + 1].lower() == "as":
            stage_name = tokens[index + 2].lower()
        image = _expand_args(raw_image, args)

        is_stage_alias = image.lower() in stages
        is_scratch = image.lower() == "scratch"
        if not is_stage_alias and not is_scratch:
            if "$" in image:
                violations.append(
                    Violation(path, number, image, "unresolved variable in base image; pin the resolved image with @sha256")
                )
            elif "@" not in image:
                violations.append(Violation(path, number, image, "missing @sha256 digest pin"))
            else:
                repository, digest = image.rsplit("@", 1)
                if not repository or not DIGEST_RE.fullmatch(digest):
                    violations.append(Violation(path, number, image, "digest must be a full sha256 digest"))

        if stage_name:
            stages.add(stage_name)
    return violations


def check_files(paths: list[Path]) -> list[Violation]:
    violations: list[Violation] = []
    for path in paths:
        violations.extend(check_dockerfile(path))
    return violations


def repository_dockerfiles(root: Path) -> list[Path]:
    return sorted(path for path in root.iterdir() if path.is_file() and path.name.startswith("Dockerfile"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", type=Path, help="Dockerfiles to check (defaults to repository Dockerfile*)")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    args = parser.parse_args(argv)

    paths = args.paths or repository_dockerfiles(args.root)
    violations = check_files(paths)
    for violation in violations:
        print(f"{violation.path}:{violation.line}: {violation.image}: {violation.reason}", file=sys.stderr)
    if violations:
        return 1
    print(f"Docker base image digest check passed ({len(paths)} files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
