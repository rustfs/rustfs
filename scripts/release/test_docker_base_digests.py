# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0

import tempfile
import unittest
from pathlib import Path

import check_docker_base_digests as checker

DIGEST = "sha256:" + "a" * 64
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class DockerBaseDigestCheckTest(unittest.TestCase):
    def check(self, content: str) -> list[checker.Violation]:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "Dockerfile"
            path.write_text(content, encoding="utf-8")
            return checker.check_dockerfile(path)

    def test_repository_dockerfiles_are_digest_pinned(self):
        paths = checker.repository_dockerfiles(REPOSITORY_ROOT)
        self.assertTrue(paths, "expected repository Dockerfiles")
        self.assertEqual(checker.check_files(paths), [])

    def test_rejects_unpinned_and_short_digest_images(self):
        violations = self.check(
            "FROM alpine:3.25.1 AS build\nFROM ubuntu:26.04\nFROM python:3.12@sha256:abc\n",
        )
        self.assertEqual([(item.line, item.image) for item in violations], [
            (1, "alpine:3.25.1"),
            (2, "ubuntu:26.04"),
            (3, "python:3.12@sha256:abc"),
        ])

    def test_accepts_pinned_scratch_and_stage_aliases(self):
        violations = self.check(
            "ARG BINARY_SOURCE=download\n"
            f"FROM alpine:3.25.1@{DIGEST} AS download\n"
            "FROM scratch AS supplied\n"
            "FROM ${BINARY_SOURCE} AS build\n"
            "FROM build AS runtime\n",
        )
        self.assertEqual(violations, [])

    def test_rejects_unresolved_base_variable(self):
        violations = self.check("FROM ${BASE_IMAGE} AS build\n")
        self.assertEqual(len(violations), 1)
        self.assertIn("unresolved variable", violations[0].reason)

    def test_cli_rejects_unpinned_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "Dockerfile"
            path.write_text("FROM alpine:3.25.1\n", encoding="utf-8")
            self.assertEqual(checker.main([str(path)]), 1)


if __name__ == "__main__":
    unittest.main()
