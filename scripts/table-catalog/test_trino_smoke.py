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

TRINO_ERRORS = SimpleNamespace(**{
    name: type(name, (Exception,), {})
    for name in ("TrinoQueryError", "TrinoConnectionError", "Http502Error", "Http503Error", "Http504Error")
})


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

    def failed_create(self, states, *, query_id="create_1", namespace=None, drop_error=None, verify_error=None):
        statements = []
        connections = []
        create = f"CREATE SCHEMA {self.run.schema}"
        drop = f"DROP SCHEMA {self.run.schema} RESTRICT"
        states = iter(states)

        def connect(**options):
            connections.append(options)
            cursor = Mock(query_id=None)

            def execute(sql):
                statements.append(sql)
                if sql == "SELECT version()":
                    cursor.fetchall.return_value = [[self.args.trino_version]]
                elif sql == create:
                    cursor.query_id = query_id
                    raise TimeoutError("lost CREATE response")
                elif "FROM system.runtime.queries" in sql:
                    state = next(states)
                    if isinstance(state, Exception):
                        raise state
                    cursor.fetchall.return_value = [[state]] if state else []
                elif sql == drop:
                    if drop_error:
                        raise drop_error
                    cursor.fetchall.return_value = []
                else:
                    self.fail(sql)

            cursor.execute.side_effect = execute
            return Mock(cursor=Mock(return_value=cursor))

        modules = {"trino.dbapi": SimpleNamespace(connect=connect), "trino.exceptions": TRINO_ERRORS}
        response = {"namespace": [namespace or self.args.namespace]}
        with tempfile.TemporaryDirectory() as temp:
            self.args.live_evidence_output = Path(temp) / "evidence.json"
            with patch.dict(sys.modules, modules), patch.object(smoke, "parse_args", return_value=self.args), \
                 patch.object(smoke.rest, "load_runtime_deps"), patch.object(smoke.rest, "discover_catalog_backing"), \
                 patch.object(smoke.rest, "signed_rest_request_expect_error", side_effect=[None, verify_error]) as absent, \
                 patch.object(smoke.rest, "signed_rest_request", return_value=response) as read, \
                 patch("time.sleep"), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(smoke.main(), 1)
            result = json.loads(self.args.live_evidence_output.read_text())
        self.assertEqual(result["status"], "fail")
        self.assertEqual(result["error"], "lost CREATE response")
        self.assertNotIn("live_conformance_evidence", result)
        self.assertEqual(statements[:2], ["SELECT version()", create])
        self.assertEqual(statements.count(create), 1)
        for options in connections:
            self.assertEqual(options["user"], self.args.trino_user)
            self.assertEqual(options["host"], self.args.trino_server)
        for options in connections[2:]:
            self.assertEqual(options["max_attempts"], 1)
            self.assertLessEqual(options["request_timeout"], self.args.timeout)
        for call in [*absent.call_args_list, *read.call_args_list]:
            self.assertEqual(call.args[2:], ("GET", self.run.ns_path))
        for call in absent.call_args_list:
            self.assertEqual(call.kwargs["expected_statuses"], {404})
        return result, statements[2:], absent.call_count

    def test_lost_create_response_only_drops_the_confirmed_empty_schema(self):
        result, statements, checks = self.failed_create(["FINISHING", "FINISHED"])
        self.assertEqual(len(statements), 3)
        for lookup in statements[:2]:
            self.assertIn("query_id = 'create_1'", lookup)
            self.assertIn('"user" = current_user', lookup)
            self.assertIn("source = 'rustfs-trino-smoke'", lookup)
            self.assertIn(f"'CREATE SCHEMA {self.run.schema}'", lookup)
        self.assertEqual(statements[-1], f"DROP SCHEMA {self.run.schema} RESTRICT")
        self.assertEqual(checks, 2)
        self.assertEqual(result["schema_cleanup"]["query_id"], "create_1")
        self.assertEqual(result["schema_cleanup"]["status"], "removed")

    def test_unconfirmed_create_never_drops_a_schema(self):
        for query_id, states in [(None, []), ("q", [None]), ("q", ["FAILED"]), ("q", ["RUNNING"] * 3)]:
            with self.subTest(query_id=query_id, states=states):
                result, statements, checks = self.failed_create(states, query_id=query_id)
                self.assertTrue(all("FROM system.runtime.queries" in sql for sql in statements))
                self.assertEqual(len(statements), len(states))
                self.assertEqual(checks, 1)
                self.assertEqual(result["schema_cleanup"]["status"], "unconfirmed")

    def test_unreadable_history_or_mismatched_namespace_stops_cleanup(self):
        for states, namespace in [([PermissionError("cannot inspect")], None), (["FINISHED"], "another_schema")]:
            with self.subTest(namespace=namespace):
                result, statements, checks = self.failed_create(states, namespace=namespace)
                self.assertEqual(len(statements), 1)
                self.assertIn("FROM system.runtime.queries", statements[0])
                self.assertEqual(checks, 1)
                self.assertEqual(result["schema_cleanup"]["status"], "failed")

    def test_lost_drop_response_verifies_absence_without_repeating_drop(self):
        for error in (TRINO_ERRORS.TrinoConnectionError("lost response"), TRINO_ERRORS.Http504Error("gateway timeout"),
                      TimeoutError("read timeout"), json.JSONDecodeError("truncated response", "", 0)):
            with self.subTest(error=error):
                result, statements, checks = self.failed_create(["FINISHED"], drop_error=error)
                self.assertEqual(statements[1:], [f"DROP SCHEMA {self.run.schema} RESTRICT"])
                self.assertEqual(checks, 2)
                self.assertEqual(result["schema_cleanup"]["status"], "removed")
                self.assertEqual(result["schema_cleanup"]["drop_error"], str(error))

    def test_lost_drop_response_requires_confirmed_absence(self):
        for error in (RuntimeError("still present"), PermissionError("cannot verify"), TimeoutError("GET timed out")):
            with self.subTest(error=error):
                result, statements, checks = self.failed_create(
                    ["FINISHED"], drop_error=TRINO_ERRORS.TrinoConnectionError("lost DROP response"), verify_error=error)
                self.assertEqual(statements[1:], [f"DROP SCHEMA {self.run.schema} RESTRICT"])
                self.assertEqual(checks, 2)
                self.assertEqual(result["schema_cleanup"]["status"], "failed")
                self.assertEqual(result["schema_cleanup"]["drop_error"], "lost DROP response")
                self.assertEqual(result["schema_cleanup"]["error"], str(error))

    def test_schema_cleanup_errors_are_separate_from_the_create_failure(self):
        for failure in ("PERMISSION_DENIED", "SCHEMA_NOT_EMPTY", "still present"):
            verify = failure == "still present"
            with self.subTest(failure=failure):
                if verify:
                    result, statements, checks = self.failed_create(["FINISHED"], verify_error=RuntimeError(failure))
                else:
                    error = TRINO_ERRORS.TrinoQueryError(failure)
                    error.error_name = failure
                    error.query_id = "drop_1"
                    result, statements, checks = self.failed_create(["FINISHED"], drop_error=error)
                self.assertEqual(statements[1:], [f"DROP SCHEMA {self.run.schema} RESTRICT"])
                self.assertEqual(checks, 2 if verify else 1)
                self.assertEqual(result["schema_cleanup"]["status"], "failed")
                self.assertNotIn("drop_error", result["schema_cleanup"])
                self.assertEqual(result["schema_cleanup"]["error"], failure)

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
