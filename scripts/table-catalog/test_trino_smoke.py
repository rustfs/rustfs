#!/usr/bin/env python3
"""Tests for the opt-in Trino Iceberg write smoke."""

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import trino_smoke as smoke


class TrinoSmokeTest(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, RUSTFS_ACCESS_KEY="example-writer", RUSTFS_SECRET_KEY="example-secret")
        env.start()
        self.addCleanup(env.stop)
        self.args = smoke.parse_args(["--catalog-name", "ice", "--read-only-catalog", "ice_ro", "--denied-catalog", "ice_denied",
                                      "--warehouse", "test-bucket", "--rest-path", "/_iceberg"])
        self.run = smoke.Smoke(self.args, None)

    def test_independent_client_and_rest_use_selected_prefix(self):
        props = smoke.rest.catalog_properties(self.args)
        self.assertEqual(props["uri"], "http://127.0.0.1:9000/_iceberg")
        self.assertEqual(props["rest.signing-name"], "s3tables")
        self.assertEqual(props["s3.region"], self.args.region)
        self.assertEqual(self.run.path, f"/_iceberg/v1/test-bucket/namespaces/{self.args.namespace}/tables/events")

    def test_pyiceberg_file_reads_use_the_requested_timeout(self):
        self.args.timeout = 12.5
        static = Mock()
        static.from_metadata.return_value.scan.return_value.to_arrow.return_value.select.return_value.to_pylist.return_value = []
        module = SimpleNamespace(StaticTable=static)
        location = "s3://test-bucket/table/metadata/v1.metadata.json"
        with patch.dict(sys.modules, {"pyiceberg.table": module}):
            self.assertEqual(smoke.read_committed_rows(self.args, location), [])
        self.assertEqual(static.from_metadata.call_args.args, (location,))
        properties = static.from_metadata.call_args.kwargs["properties"]
        self.assertEqual(properties["s3.connect-timeout"], "12.5")
        self.assertEqual(properties["s3.request-timeout"], "12.5")

    def test_deployed_catalogs_must_use_selected_rest_prefix(self):
        with tempfile.TemporaryDirectory() as directory:
            self.args.catalog_dir = Path(directory)
            for name, profile in (("ice", "write"), ("ice_ro", "read-only"), ("ice_denied", "write")):
                properties = smoke.engines.trino_catalog_properties(
                    endpoint=self.args.endpoint, warehouse=self.args.bucket, access_key=self.args.access_key,
                    secret_key=self.args.secret_key, region=self.args.region, rest_path="/_iceberg",
                    rest_signing_name="s3tables", profile=profile,
                )
                (self.args.catalog_dir / f"{name}.properties").write_text(properties)
            routes = smoke.deployed_catalogs(self.args)
            self.assertEqual(routes["ice_ro"]["iceberg.security"], "read_only")
            self.assertNotIn(self.args.secret_key, json.dumps(routes))
            props = self.args.catalog_dir / "ice_denied.properties"
            props.write_text(props.read_text().replace("/_iceberg", "/iceberg"))
            with self.assertRaisesRegex(ValueError, "ice_denied: deployed iceberg.rest-catalog.uri"):
                smoke.deployed_catalogs(self.args)

    def test_catalog_name_cannot_escape_catalog_dir(self):
        self.args.catalog_name = "../another"
        with self.assertRaisesRegex(ValueError, "file names"):
            smoke.deployed_catalogs(self.args)

    def test_same_row_count_with_wrong_values_fails_reload(self):
        before = {"uuid": "uuid1", "fields": [(1, "id", "long"), (2, "label", "string")], "snapshot": None,
                  "snapshots": [], "schema_id": 0, "location": "v0"}
        after = dict(before, snapshot=1, snapshots=[1], location="v1")
        self.run.state = Mock(side_effect=[before, after])
        self.run.sql = Mock(side_effect=[[], [[2]], [[1, "one"], [2, "one"]]])
        with self.assertRaisesRegex(ValueError, "reload: expected"):
            self.run.exercise()
        self.assertNotIn("select-reload", self.run.checks)

    def test_schema_change_preserves_table_identity_and_snapshots(self):
        before = {"uuid": "uuid1", "fields": [(1, "id", "long")], "snapshot": 42, "snapshots": [42],
                  "schema_id": 0, "location": "v1"}
        after = dict(before, fields=before["fields"] + [(2, "note", "string")], schema_id=1, location="v2")
        smoke.verify_add_column(before, after)
        for change in ({"uuid": "other"}, {"snapshot": 43}, {"snapshots": [41, 42]}, {"schema_id": 0}, {"location": "v1"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                smoke.verify_add_column(before, dict(after, **change))

    def test_commit_error_requires_a_conflict_to_retry(self):
        cause = {"type": "org.apache.iceberg.exceptions.CommitFailedException", "message": "commit requirement failed: ref changed"}
        error = SimpleNamespace(error_name="ICEBERG_COMMIT_ERROR", failure_info={"cause": cause})
        self.assertTrue(smoke.is_commit_conflict(error))
        cause["message"] = "Unexpected storage failure"
        self.assertFalse(smoke.is_commit_conflict(error))
        cause.update(type="java.io.IOException", message="conflict")
        self.assertFalse(smoke.is_commit_conflict(error))

    def test_existing_namespace_is_never_cleaned_up(self):
        with patch.object(self.run, "sql", return_value=[[self.args.trino_version]]) as sql, \
             patch.object(smoke.rest, "discover_catalog_backing"), \
             patch.object(smoke.rest, "signed_rest_request_expect_error", side_effect=RuntimeError("namespace already exists")), \
             patch.object(self.run, "cleanup") as cleanup:
            with self.assertRaisesRegex(RuntimeError, "namespace already exists"):
                self.run.run()
            sql.assert_called_once_with("SELECT version()")
            cleanup.assert_not_called()

    def test_unregister_is_verified_before_dropping_the_namespace(self):
        with patch.object(self.run, "sql") as sql, patch.object(smoke.rest, "signed_rest_request"), \
             patch.object(smoke.rest, "signed_rest_request_expect_error", side_effect=RuntimeError("table still exists")):
            with self.assertRaisesRegex(RuntimeError, "table still exists"):
                self.run.cleanup()
            sql.assert_called_once()
            self.assertIn("system.unregister_table", sql.call_args.args[0])

    def test_cleanup_failure_prevents_pass_evidence(self):
        with tempfile.TemporaryDirectory() as temp:
            self.args.live_evidence_output = Path(temp) / "evidence.json"
            with patch.object(smoke, "parse_args", return_value=self.args), patch.object(smoke.rest, "load_runtime_deps"), \
                 patch.object(smoke.rest, "discover_catalog_backing"), patch.object(smoke.rest, "signed_rest_request_expect_error"), \
                 patch.object(smoke.rest, "signed_rest_request"), patch.object(smoke.Smoke, "sql", return_value=[[self.args.trino_version]]), \
                 patch.object(smoke.Smoke, "exercise", return_value=("s3://test-bucket/metadata", 5)), \
                 patch.object(smoke.Smoke, "cleanup", side_effect=RuntimeError("cleanup failed")), \
                 contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(smoke.main(), 1)
            result = json.loads(self.args.live_evidence_output.read_text())
            self.assertEqual(result["status"], "fail")
            self.assertEqual(result["error"], "cleanup failed")
            self.assertNotIn("live_conformance_evidence", result)


if __name__ == "__main__":
    unittest.main()
