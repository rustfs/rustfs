#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Offline regression tests for the S3 Vectors compatibility runner."""

from contextlib import redirect_stderr, redirect_stdout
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
        for rustfs in (True, False):
            with self.subTest(rustfs=rustfs), self.assertRaisesRegex(RuntimeError, "DeleteVectorBucket.*409"):
                with compat.CreatedResources(wire, is_rustfs=rustfs) as owned:
                    owned.buckets.append("sample")

    def test_used_bucket_requires_delete_absence_and_immediate_recreation(self):
        driver = Mock()
        wire = Mock()
        wire.call.return_value = response()
        missing = response(404, code="NotFoundException")
        conflict = response(409, code="ConflictException")
        bucket = response(body={"vectorBucketArn": "bucket"})
        vectors = response(body={"vectors": [{"key": "v1"}, {"key": "v2"}]})

        for deleted, after, recreated, error in (
            (conflict, missing, bucket, "DeleteVectorBucket failed with 409"),
            (response(), bucket, bucket, "GetVectorBucket after delete returned 200"),
            (response(), missing, conflict, "CreateVectorBucket failed with 409"),
            (response(), missing, bucket, None),
        ):
            with self.subTest(error=error):
                replies = {
                    "CreateVectorBucket": iter([bucket, bucket, conflict, recreated]),
                    "GetVectorBucket": iter([bucket, missing, after]),
                    "ListVectorBuckets": iter([response(body={"vectorBuckets": [
                        {"vectorBucketName": "sample-main"}, {"vectorBucketName": "sample-sib"},
                    ]})]),
                    "PutVectorBucketDefaultIndexMode": iter([response(), response(400, code="ValidationException")]),
                    "GetVectorBucketPolicy": iter([missing, response()]),
                    "ListTagsForResource": iter([response(body={"tags": {"extra": "1"}}), response(body={"tags": {}})]),
                    "CreateIndex": iter([response(body={"indexArn": "index"})]),
                    "ListIndexes": iter([response(body={"indexes": [{"indexName": "idx.search"}]}), response(body={"indexes": []})]),
                    "GetVectors": iter([vectors]),
                    "ListVectors": iter([vectors]),
                    "DeleteVectorBucket": iter([conflict, response(), deleted, response()]),
                }
                driver.call.side_effect = lambda op, params: next(replies[op]) if op in replies else response()
                wire.reset_mock()
                if error:
                    with self.assertRaisesRegex(AssertionError, error):
                        compat.run_22_op_suite(driver, wire, True, "sample")
                else:
                    report = compat.run_22_op_suite(driver, wire, True, "sample")
                    self.assertEqual(len(report["executed_operations"]), 22)
                    selector = {"vectorBucketName": "sample-main"}
                    self.assertEqual(driver.call.call_args_list[-4:], [
                        call("CreateVectorBucket", selector), call("ListTagsForResource", {"resourceArn": "bucket"}),
                        call("ListIndexes", selector), call("DeleteVectorBucket", selector),
                    ])
                if deleted.status == 409:
                    wire.call.assert_called_once_with("DeleteVectorBucket", {"vectorBucketName": "sample-main"})
                else:
                    wire.call.assert_not_called()


def boundary_specs():
    root = Path(__file__).resolve().parents[2]
    path = root / "rustfs/src/app/vector_usecase/tests/fixtures/list_vectors_pagination_samples.json"
    return json.loads(path.read_text(encoding="utf-8"))["pr10_sixty_mb_boundary_specs"]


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

    def test_large_profile_executes_fixture_probes_and_checks_each_segment(self):
        rows = []

        def dispatch(op, params):
            if op == "CreateIndex":
                rows.clear()
                return response(body={"indexArn": "index"})
            if op == "PutVectors":
                rows.extend(params["vectors"])
            if op == "ListVectors":
                segment = params.get("segmentIndex", 0)
                width = params.get("segmentCount", 1)
                subset = rows[segment::width]
                fields = {"key"}
                if params.get("returnData"):
                    fields.add("data")
                if params.get("returnMetadata"):
                    fields.add("metadata")
                out = {}
                if len(subset) == 642 and len(fields) == 3:
                    if "nextToken" not in params:
                        subset = subset[:641]
                        out["nextToken"] = "continue"
                    else:
                        self.assertEqual(params["nextToken"], "continue")
                        subset = subset[641:]
                out["vectors"] = [{field: row[field] for field in fields} for row in subset]
                return response(body=out)
            return response()

        wire = SimpleNamespace(call=dispatch)
        with patch.object(compat, "deterministic_ascii_payload", return_value="a" * 96_000):
            samples = compat.collect_list_vectors_samples(wire, "all", "sample", is_rustfs=True)
        self.assertEqual(len(samples), 13)
        for case in boundary_specs():
            count = case["record_count"]
            req = case["request"]
            params = {"maxResults": req["max_results"], "returnData": req["return_data"], "returnMetadata": req["return_metadata"]}
            if req["segment_count"]:
                params["segmentCount"] = req["segment_count"]
            matches = [s for s in samples if s["total_items"] == count and s["request"] == params]
            self.assertEqual(len(matches), 1, case["case_id"])
            self.assertEqual(matches[0]["dimension"], case["dimension"])
            pages = matches[0]["pages"]
            self.assertEqual(sum(page["raw_logical_dataset_bytes"] for page in pages), case["total_raw_logical_bytes"])
            if req["segment_count"]:
                self.assertEqual([page["segment_index"] for page in pages], list(range(16)))
            else:
                self.assertEqual(pages[0]["projected_raw_column_bytes"], 8 * count)
        full = next(s for s in samples if s["total_items"] == 642 and s["projection"] == "true-true")
        self.assertEqual([p["item_count"] for p in full["pages"]], [641, 1])
        self.assertEqual(full["pages"][0]["last_key"], "vec-0640")
        self.assertEqual(full["pages"][1]["first_key"], "vec-0641")

    def test_segment_tokens_are_independent_and_keys_form_a_partition(self):
        records = [compat.generate_large_metadata_record(42, i, 2, "blob", 8) for i in range(4)]
        by_key = {r["wire"]["key"]: r for r in records}
        wire = Mock()
        params = {"maxResults": 1, "segmentCount": 2}

        def page(n, more=False):
            body = {"vectors": [{"key": records[n]["wire"]["key"]}]}
            if more:
                body["nextToken"] = "same"
            return response(body=body)

        wire.call.side_effect = [page(0, True), page(2), page(1, True), page(3)]
        sample = compat._list_vectors_sample(wire, "index", by_key, "small", "keys", params, True)
        self.assertEqual([p["segment_index"] for p in sample["pages"]], [0, 0, 1, 1])
        self.assertNotIn("nextToken", wire.call.call_args_list[2].args[1])
        for second, error in [([page(0)], "repeated key"), ([page(1)], "missing 1 keys")]:
            wire.call.side_effect = [page(0, True), page(2), *second]
            with self.assertRaisesRegex(AssertionError, error):
                compat._list_vectors_sample(wire, "index", by_key, "small", "keys", params, True)

    def test_aws_page_boundaries_are_observations_and_projections_are_checked(self):
        wire = Mock()
        keys = ["vec-0000", "vec-0001"]
        records = {key: compat.generate_large_metadata_record(42, i, 2, "blob", 8) for i, key in enumerate(keys)}
        pages = [
            response(body={"vectors": [{"key": keys[0]}], "nextToken": "continue"}),
            response(body={"vectors": [{"key": keys[1]}]}),
        ]
        params = {"maxResults": 1000}
        wire.call.side_effect = pages
        sample = compat._list_vectors_sample(wire, "index", records, "small", "keys", params, False)
        self.assertEqual([p["item_count"] for p in sample["pages"]], [1, 1])
        wire.call.side_effect = pages
        with self.assertRaisesRegex(AssertionError, "ended the page"):
            compat._list_vectors_sample(wire, "index", records, "small", "keys", params, True)
        wire.call.side_effect = pages
        with self.assertRaisesRegex(AssertionError, "incorrect metadata"):
            compat._list_vectors_sample(wire, "index", records, "small", "metadata", {**params, "returnMetadata": True}, False)

    def test_booleans_cannot_replace_numbers_in_returned_fields(self):
        record = compat.generate_large_metadata_record(42, 0, 2, "blob", 8)
        row = record["wire"]
        row["data"]["float32"] = [0.0, 1.0]
        records = {row["key"]: record}
        params = {"maxResults": 1, "returnData": True, "returnMetadata": True}
        wire = Mock()
        for field, changed in (("data", {"float32": [0.0, True]}), ("metadata", dict(row["metadata"], seq=False))):
            with self.subTest(field=field), self.assertRaisesRegex(AssertionError, "incorrect " + field):
                wire.call.return_value = response(body={"vectors": [{**row, field: changed}]})
                compat._list_vectors_sample(wire, "index", records, "small", "all", params, True)
        self.assertTrue(compat._same_json([0, 1.0], [0.0, 1]))

    def test_dual_report_keeps_different_page_sizes_when_operation_comparison_fails(self):
        def sample(counts):
            pages = [{"item_count": n, "segment_index": None} for n in counts]
            return [{"dataset": "sample", "projection": "true-true", "pages": pages}]

        argv = ["runner", "--target", "dual", "--rustfs-endpoint", "http://127.0.0.1:1", "--output-json", "report.json"]
        local = {"normalized_steps": compat.normalize_for_comparison({"query_hybrid": {"score": 0}}, "local")}
        aws = {"normalized_steps": compat.normalize_for_comparison({"query_hybrid": {"score": False}}, "aws")}
        stdout = io.StringIO()
        with (
            patch.object(sys, "argv", argv),
            patch.dict(os.environ, AWS_ACCESS_KEY_ID="unused", AWS_SECRET_ACCESS_KEY="unused"),
            patch.object(compat, "run_22_op_suite", side_effect=[local, aws]),
            patch.object(compat, "collect_list_vectors_samples", side_effect=[sample([16]), sample([15, 1])]),
            patch.object(Path, "write_text") as write,
            redirect_stdout(stdout),
            self.assertRaisesRegex(AssertionError, "normalized mismatch"),
        ):
            compat.main()
        write.assert_called_once_with(stdout.getvalue(), encoding="utf-8")
        report = json.loads(stdout.getvalue())
        self.assertFalse(report["dual_comparison"]["matching_steps"])
        self.assertFalse(report["dual_comparison"]["list_vectors_page_sizes_match"])
        self.assertEqual(report["targets"]["aws"]["list_vectors_samples"], sample([15, 1]))

    def test_generated_sizes_match_rust_fixture(self):
        report = compat.run_self_test()
        for spec in boundary_specs():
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
