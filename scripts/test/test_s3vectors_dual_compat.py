#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Offline regression tests for the S3 Vectors compatibility runner."""

from contextlib import redirect_stderr
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

import s3vectors_dual_compat as compat


def response(status=200, body=None, code=None):
    return compat.S3VectorsResponse(status, body or {}, b"", code)


class CleanupTests(unittest.TestCase):
    def test_failed_sibling_creation_only_deletes_owned_bucket(self):
        driver = Mock()
        wire = Mock()
        driver.call.side_effect = [response(body={"vectorBucketArn": "main"}), response(409)]
        wire.call.return_value = response()
        with self.assertRaisesRegex(AssertionError, "CreateVectorBucket failed with 409"):
            compat.run_22_op_suite(driver, wire, False, "sample")
        wire.call.assert_called_once_with("DeleteVectorBucket", {"vectorBucketName": "sample-main"})

    def test_failed_put_preserves_error_and_attempts_both_deletes(self):
        wire = Mock()
        failure = RuntimeError("PutVectors failed")
        wire.call.side_effect = [
            response(), response(body={"indexArn": "index"}), failure,
            OSError("connection closed"), response(409, code="ConflictException"),
        ]
        stderr = io.StringIO()
        with redirect_stderr(stderr), self.assertRaises(RuntimeError) as caught:
            compat.collect_list_vectors_samples(wire, "1mib", "sample")
        self.assertIs(caught.exception, failure)
        self.assertEqual(wire.call.call_args_list[-2:], [
            call("DeleteIndex", {"vectorBucketName": "sample-lv", "indexName": "lv.16x96k-1mib"}),
            call("DeleteVectorBucket", {"vectorBucketName": "sample-lv"}),
        ])
        diagnostics = stderr.getvalue() + " ".join(getattr(failure, "__notes__", []))
        self.assertIn("connection closed", diagnostics)
        self.assertIn("ConflictException", diagnostics)

    def test_cleanup_failure_fails_successful_run(self):
        wire = Mock()
        wire.call.return_value = response(409, code="ConflictException")
        with self.assertRaisesRegex(RuntimeError, "DeleteVectorBucket.*409"):
            with compat.CreatedResources(wire, is_rustfs=False) as owned:
                owned.buckets.append("sample")


class PaginationTests(unittest.TestCase):
    def test_duplicate_missing_and_nonterminating_pages_fail(self):
        first = [{"key": f"vec-{i:04}"} for i in range(8)]
        cases = [
            ({"vectors": first}, "repeated key"),
            ({"vectors": []}, "missing 8 keys"),
            ({"vectors": [], "nextToken": "next"}, "non-terminating pagination"),
        ]
        for page, expected in cases:
            with self.subTest(expected=expected):
                wire = Mock()
                wire.call.side_effect = [
                    response(), response(body={"indexArn": "index"}), response(),
                    response(body={"vectors": first, "nextToken": "next"}), response(body=page),
                    response(), response(),
                ]
                with self.assertRaisesRegex(AssertionError, expected):
                    compat.collect_list_vectors_samples(wire, "1mib", "sample")
                self.assertEqual([c.args[0] for c in wire.call.call_args_list[-2:]], ["DeleteIndex", "DeleteVectorBucket"])

    def test_generated_sizes_match_rust_fixture(self):
        root = Path(__file__).resolve().parents[2]
        path = root / "rustfs/src/app/vector_usecase/tests/fixtures/list_vectors_pagination_samples.json"
        fixture = json.loads(path.read_text(encoding="utf-8"))
        report = compat.run_self_test()
        for spec in fixture["pr10_sixty_mb_boundary_specs"]:
            count = str(spec["record_count"])
            self.assertEqual(report["raw_logical_bytes_by_record_count"][count], spec["total_raw_logical_bytes"])


class DriverTests(unittest.TestCase):
    def test_boto3_nested_members_select_wire_before_dispatch(self):
        driver = object.__new__(compat.Boto3Driver)
        driver._fallback = Mock()
        driver._botocore = SimpleNamespace(__version__="stub")
        driver._allow_fallback = True
        driver.wire_operations = set()
        driver.native_ops = {"CreateIndex"}
        driver.client = Mock()
        member = SimpleNamespace(type_name="structure", is_document_type=False, members={})
        fields = SimpleNamespace(type_name="list", member=member)
        metadata = SimpleNamespace(type_name="structure", is_document_type=False, members={})
        shape = SimpleNamespace(type_name="structure", is_document_type=False, members={"metadataConfiguration": metadata})
        driver.client.meta.service_model.operation_model.return_value.input_shape = shape
        params = {"metadataConfiguration": {"textSearchConfigurations": [{"metadataKey": "title"}]}}
        with patch.dict(sys.modules, {"botocore.exceptions": SimpleNamespace(ClientError=Exception)}):
            driver.call("CreateIndex", params)
            driver._fallback.call.assert_called_once_with("CreateIndex", params)
            self.assertEqual(driver.wire_operations, {"CreateIndex"})
            driver._allow_fallback = False
            metadata.members["textSearchConfigurations"] = fields
            with self.assertRaisesRegex(RuntimeError, "cannot model"):
                driver.call("CreateIndex", params)
            driver.client.create_index.assert_not_called()
            member.members["metadataKey"] = SimpleNamespace(type_name="string")
            driver.client.create_index.return_value = {"indexArn": "index"}
            self.assertEqual(driver.call("CreateIndex", params).body["indexArn"], "index")

    def test_cli_connection_error_is_not_a_validation_response(self):
        wire = compat.SigV4Driver("http://127.0.0.1:1", "us-east-1", "", "")
        with patch.object(subprocess, "check_output", side_effect=["aws-cli/2", "  + list-vectors"]):
            driver = compat.AwsCliDriver(wire, False)
        proc = subprocess.CompletedProcess(["aws"], 255, "", "Could not connect to the endpoint URL")
        with patch.object(subprocess, "run", return_value=proc):
            with self.assertRaisesRegex(RuntimeError, "Could not connect"):
                driver.call("ListVectors", {})
            proc.stderr = "An error occurred (ValidationException) when calling the ListVectors operation"
            result = driver.call("ListVectors", {})
            self.assertEqual((result.status, result.error_code), (400, "ValidationException"))

    def test_relative_binary_is_resolved_before_switching_directory(self):
        with patch.object(subprocess, "Popen", side_effect=OSError("stop at spawn")) as spawn:
            with self.assertRaisesRegex(OSError, "stop at spawn"):
                with compat.spawned_rustfs_server(os.path.relpath(sys.executable)):
                    self.fail("unexpected server startup")
        self.assertEqual(Path(spawn.call_args.args[0][0]), Path(sys.executable).resolve())


if __name__ == "__main__":
    unittest.main()
