#!/usr/bin/env python3
# Copyright 2024 RustFS Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Contract tests for the registered gateway operation inventory."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import api_coverage  # noqa: E402

class ImplementedOperationsTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.handlers = self.root / api_coverage.HANDLERS
        self.handlers.mkdir(parents=True)
        self.write("mod", "static OPERATIONS: OperationTable = &[write::ROWS];")

    def write(self, module: str, source: str) -> None:
        (self.handlers / f"{module}.rs").write_text(source, encoding="utf-8")

    def rows(self, items: str) -> None:
        self.write("write", f"const ROWS: &[OpRow] = &[{items}];")

    def run_report(self, *args: str) -> str:
        self.rows("row::<dto::GetObject>()")
        report = self.root / "report.md"
        with patch.object(api_coverage, "project_root", return_value=self.root), patch(
            "sys.argv", ["api_coverage.py", *args, "--output", str(report)]
        ):
            self.assertEqual(api_coverage.main(), 0)
        return report.read_text(encoding="utf-8")

    def test_default_report_uses_pinned_trait(self) -> None:
        git_url = "https://github.com/s3s-project/s3s"
        rev = "a" * 40
        (self.root / "rustfs/Cargo.toml").write_text(
            f'[dependencies]\ns3s = {{ git = "{git_url}", rev = "{rev}" }}', encoding="utf-8"
        )
        trait = self.root / "s3_trait.rs"
        trait.write_text("trait S3 { async fn put_object(&self); }", encoding="utf-8")
        with patch.object(api_coverage, "locate_trait_source", return_value=trait) as locate:
            report = self.run_report()
        locate.assert_called_once_with(git_url, rev)
        self.assertIn(f"s3s trait revision: `{rev}`", report)
        self.assertIn("## Missing operations (1)\n\n- `put_object`", report)

    def test_local_report_without_manifest_or_network(self) -> None:
        trait = self.root / "s3_trait.rs"
        trait.write_text("trait S3 { async fn get_object(&self); }", encoding="utf-8")
        with patch("subprocess.run") as run:
            report = self.run_report("--s3s-trait", str(trait))
        run.assert_not_called()
        self.assertIn(f"local file: `{trait}`", report)
        self.assertIn("## Implemented operations (1)\n\n- `get_object`", report)

    def test_only_installed_rows_count(self) -> None:
        self.rows("row::<dto::ListObjectsV2>(), super::post::ROW,")
        self.write("post", "const ROW: OpRow = OpRow { name: dto::PostObject::NAME, register: bind };")
        self.write("unused", "const ROWS: &[OpRow] = &[row::<dto::DeleteObject>()];")
        self.assertEqual(api_coverage.implemented_operations(self.root), {"list_objects_v2", "post_object"})

    def test_missing_family_fails(self) -> None:
        with self.assertRaises(FileNotFoundError):
            api_coverage.implemented_operations(self.root)

    def test_duplicate_registration_fails(self) -> None:
        self.rows("row::<dto::GetObject>(), row::<dto::GetObject>()")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            api_coverage.implemented_operations(self.root)

    def test_unknown_registration_fails(self) -> None:
        self.rows("other_registration()")
        with self.assertRaisesRegex(ValueError, "unknown registration"):
            api_coverage.implemented_operations(self.root)

    def test_missing_custom_row_fails(self) -> None:
        self.rows("super::post::ROW")
        self.write("post", "const DIFFERENT: OpRow = OpRow { name: dto::PostObject::NAME, register: bind };")
        with self.assertRaisesRegex(ValueError, "missing or ambiguous"):
            api_coverage.implemented_operations(self.root)


if __name__ == "__main__":
    unittest.main()
