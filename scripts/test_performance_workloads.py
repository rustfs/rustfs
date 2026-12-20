#!/usr/bin/env python3
"""Contract tests for performance_workloads.py (rustfs/rustfs#9849)."""

from __future__ import annotations

import json
import threading
import unittest
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

import performance_workloads as workload


class FakeError(Exception):
    def __init__(self, code: str):
        self.response = {"Error": {"Code": code}}
        super().__init__(code)


class FakeS3:
    """In-memory S3 double covering the operations the runner uses."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.objects: dict[tuple[str, str], int] = {}
        self.versions: dict[tuple[str, str], list[dict]] = {}
        self.versioning: str | None = None
        self.uploads: dict[tuple[str, str, str], dict[int, int]] = {}
        self.fail_puts: set[str] = set()
        self.fail_upload_parts: set[tuple[str, int]] = set()
        self.fail_delete_keys: set[str] = set()
        self.hidden_keys: set[str] = set()

    def put_object(self, Bucket, Key, Body, **kwargs):
        if Key in self.fail_puts:
            raise FakeError("InternalError")
        with self.lock:
            self.objects[(Bucket, Key)] = len(Body)
            if self.versioning == "Enabled":
                self.versions.setdefault((Bucket, Key), []).append(
                    {"Key": Key, "VersionId": uuid.uuid4().hex, "Size": len(Body), "IsDeleteMarker": False}
                )
        return {}

    def get_bucket_versioning(self, Bucket, **kwargs):
        with self.lock:
            return {"Status": self.versioning} if self.versioning else {}

    def put_bucket_versioning(self, Bucket, VersioningConfiguration, **kwargs):
        with self.lock:
            self.versioning = VersioningConfiguration["Status"]
        return {}

    def delete_object(self, Bucket, Key, VersionId=None, **kwargs):
        with self.lock:
            if VersionId:
                records = self.versions.get((Bucket, Key), [])
                self.versions[(Bucket, Key)] = [record for record in records if record["VersionId"] != VersionId]
                self.refresh_latest(Bucket, Key)
            elif self.versioning == "Enabled":
                self.versions.setdefault((Bucket, Key), []).append(
                    {"Key": Key, "VersionId": uuid.uuid4().hex, "Size": 0, "IsDeleteMarker": True}
                )
                self.objects.pop((Bucket, Key), None)
            else:
                self.objects.pop((Bucket, Key), None)
        return {}

    def refresh_latest(self, Bucket, Key):
        records = [record for record in self.versions.get((Bucket, Key), []) if not record["IsDeleteMarker"]]
        if records:
            self.objects[(Bucket, Key)] = records[-1]["Size"]
        else:
            self.objects.pop((Bucket, Key), None)

    def list_object_versions(self, Bucket, Prefix="", MaxKeys=1000, KeyMarker=None, VersionIdMarker=None, **kwargs):
        with self.lock:
            entries = []
            for bucket, key in sorted(self.versions):
                if bucket != Bucket or not key.startswith(Prefix):
                    continue
                entries.extend((key, record) for record in reversed(self.versions[(bucket, key)]))
            start = 0
            if KeyMarker:
                for index, (key, record) in enumerate(entries):
                    if key == KeyMarker and (VersionIdMarker is None or record["VersionId"] == VersionIdMarker):
                        start = index + 1
                        break
                    if key > KeyMarker:
                        start = index
                        break
            page = entries[start : start + MaxKeys]
            truncated = start + len(page) < len(entries)
            response = {
                "Versions": [record for _, record in page if not record["IsDeleteMarker"]],
                "DeleteMarkers": [record for _, record in page if record["IsDeleteMarker"]],
                "IsTruncated": truncated,
            }
            if truncated and page:
                response["NextKeyMarker"] = page[-1][0]
                response["NextVersionIdMarker"] = page[-1][1]["VersionId"]
            return response

    def list_objects_v2(self, Bucket, Prefix="", MaxKeys=1000, ContinuationToken=None):
        with self.lock:
            keys = sorted(
                key
                for (bucket, key) in self.objects
                if bucket == Bucket and key.startswith(Prefix) and key not in self.hidden_keys
            )
            sizes = {key: self.objects[(Bucket, key)] for key in keys}
        offset = int(ContinuationToken or 0)
        page = keys[offset : offset + MaxKeys]
        truncated = offset + len(page) < len(keys)
        response = {
            "Contents": [{"Key": key, "Size": sizes[key]} for key in page],
            "IsTruncated": truncated,
            "KeyCount": len(page),
        }
        if truncated:
            response["NextContinuationToken"] = str(offset + len(page))
        return response

    def delete_objects(self, Bucket, Delete, **kwargs):
        deleted = []
        errors = []
        with self.lock:
            for item in Delete["Objects"]:
                key = item["Key"]
                version_id = item.get("VersionId")
                if key in self.fail_delete_keys:
                    errors.append({"Key": key, "Code": "AccessDenied"})
                    continue
                if version_id:
                    records = self.versions.get((Bucket, key), [])
                    self.versions[(Bucket, key)] = [
                        record for record in records if record["VersionId"] != version_id
                    ]
                    self.refresh_latest(Bucket, key)
                else:
                    self.objects.pop((Bucket, key), None)
                deleted.append({"Key": key})
        return {"Deleted": deleted, "Errors": errors}

    def create_multipart_upload(self, Bucket, Key, **kwargs):
        upload_id = uuid.uuid4().hex
        with self.lock:
            self.uploads[(Bucket, Key, upload_id)] = {}
        return {"UploadId": upload_id}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body, **kwargs):
        if (Key, PartNumber) in self.fail_upload_parts:
            raise FakeError("SlowDown")
        with self.lock:
            self.uploads[(Bucket, Key, UploadId)][PartNumber] = len(Body)
        return {"ETag": f'"etag-{PartNumber}"'}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload, **kwargs):
        with self.lock:
            parts = self.uploads.pop((Bucket, Key, UploadId))
            self.objects[(Bucket, Key)] = sum(parts.values())
        return {"ETag": '"complete"'}

    def abort_multipart_upload(self, Bucket, Key, UploadId, **kwargs):
        with self.lock:
            self.uploads.pop((Bucket, Key, UploadId), None)
        return {}

    def head_object(self, Bucket, Key, **kwargs):
        with self.lock:
            if (Bucket, Key) not in self.objects:
                raise FakeError("NoSuchKey")
            return {"ContentLength": self.objects[(Bucket, Key)]}


def make_args(workload_name: str, **overrides):
    args = workload.parse_args(
        [workload_name, "--endpoint", "http://example.invalid", "--bucket", "bucket", "--output", "-"]
    )
    for key, value in overrides.items():
        setattr(args, key, value)
    return args


class LatencyTests(unittest.TestCase):
    def test_latency_summary_uses_exact_percentiles(self):
        summary = workload.latency_summary([1.0, 2.0, 3.0, 4.0])
        self.assertEqual(summary, {"p50_ms": 2.5, "p95_ms": 3.85, "p99_ms": 3.97, "max_ms": 4.0})

    def test_latency_summary_keeps_keys_for_empty_samples(self):
        self.assertEqual(
            workload.latency_summary([]),
            {"p50_ms": None, "p95_ms": None, "p99_ms": None, "max_ms": None},
        )


class ListWorkloadTests(unittest.TestCase):
    def test_list_pages_and_verifies_the_seeded_object_count(self):
        client = FakeS3()
        args = make_args("list", seed_objects=5, page_size=2, object_size=16, seed_concurrency=2)
        document = workload.execute(args, client)

        result = document["workloads"][0]
        self.assertEqual(result["name"], "list")
        self.assertEqual(result["summary"]["operations"], 3)
        self.assertEqual(result["summary"]["objects"], 5)
        self.assertEqual(result["verification"], {"passed": True, "expected_objects": 5, "observed_objects": 5})
        self.assertEqual(document["schema_version"], 1)

    def test_list_fails_closed_when_a_seeded_object_is_missing(self):
        client = FakeS3()
        client.hidden_keys.add("perf/runs/run/list/00000000")
        args = make_args("list", seed_objects=5, page_size=2, object_size=16, run_id="run")
        with self.assertRaises(workload.VerificationError):
            workload.execute(args, client)

    def test_list_no_verify_skips_the_count_check(self):
        client = FakeS3()
        client.hidden_keys.add("perf/runs/run/list/00000000")
        args = make_args("list", seed_objects=5, page_size=2, object_size=16, run_id="run", no_verify=True)
        document = workload.execute(args, client)
        self.assertIsNone(document["workloads"][0]["verification"]["passed"])

    def test_list_max_pages_requires_no_verify_to_accept_a_partial_walk(self):
        client = FakeS3()
        args = make_args("list", seed_objects=5, page_size=2, object_size=16, run_id="run", max_pages=1)
        with self.assertRaises(workload.VerificationError):
            workload.execute(args, client)

        args = make_args(
            "list", seed_objects=5, page_size=2, object_size=16, run_id="run", max_pages=1, no_verify=True
        )
        document = workload.execute(args, client)
        self.assertIsNone(document["workloads"][0]["verification"]["passed"])

    def test_all_workloads_validate_seed_options(self):
        for overrides in ({"seed_objects": -1}, {"object_size": 0}, {"seed_concurrency": 0}):
            args = make_args("all", **overrides)
            with self.assertRaises(workload.WorkloadError):
                workload.validate(args)


class DeleteWorkloadTests(unittest.TestCase):
    def test_delete_batches_every_seeded_object_and_verifies_absence(self):
        client = FakeS3()
        args = make_args(
            "delete", seed_objects=25, batch_size=10, concurrency=2, object_size=8, seed_concurrency=4, run_id="run"
        )
        document = workload.execute(args, client)

        result = document["workloads"][0]
        self.assertEqual(result["summary"]["operations"], 3)
        self.assertEqual(result["summary"]["objects"], 25)
        self.assertTrue(result["verification"]["passed"])
        self.assertEqual(client.objects, {})

    def test_delete_reports_per_key_errors(self):
        client = FakeS3()
        client.fail_delete_keys.add("perf/runs/run/delete/00000003")
        args = make_args(
            "delete", seed_objects=5, batch_size=10, concurrency=1, object_size=8, run_id="run"
        )
        with self.assertRaises(workload.WorkloadError):
            workload.execute(args, client)

    def test_delete_batch_size_is_capped(self):
        args = make_args("delete", batch_size=1001)
        with self.assertRaises(workload.WorkloadError):
            workload.validate(args)


class MultipartWorkloadTests(unittest.TestCase):
    def test_single_part_uploads_complete_and_verify_size(self):
        client = FakeS3()
        args = make_args("multipart", uploads=2, parts=1, part_size=1024, concurrency=2, run_id="run")
        document = workload.execute(args, client)

        result = document["workloads"][0]
        self.assertEqual(result["summary"]["operations"], 2)
        self.assertEqual(result["summary"]["objects"], 2)
        self.assertEqual(result["summary"]["bytes"], 2048)
        self.assertTrue(result["verification"]["passed"])
        self.assertEqual(sorted(client.objects.values()), [1024, 1024])

    def test_non_final_part_size_is_rejected(self):
        args = make_args("multipart", parts=2, part_size=1024)
        with self.assertRaises(workload.WorkloadError):
            workload.validate(args)

    def test_no_verify_reports_no_checked_uploads(self):
        client = FakeS3()
        args = make_args(
            "multipart", uploads=2, parts=1, part_size=1024, concurrency=2, run_id="run", no_verify=True
        )
        document = workload.execute(args, client)
        self.assertEqual(document["workloads"][0]["verification"], {"passed": None, "checked_uploads": None})

    def test_failed_part_aborts_the_upload(self):
        client = FakeS3()
        args = make_args(
            "multipart", uploads=1, parts=1, part_size=1024, concurrency=1, run_id="run"
        )
        client.fail_upload_parts.add(("perf/runs/run/multipart/00000000", 1))
        with self.assertRaises(FakeError):
            workload.execute(args, client)
        self.assertEqual(client.uploads, {})


class ChurnWorkloadTests(unittest.TestCase):
    def test_churn_writes_versions_and_leaves_delete_markers(self):
        client = FakeS3()
        args = make_args(
            "churn",
            churn_keys=3,
            churn_cycles=2,
            versions_per_cycle=2,
            object_size=8,
            batch_size=2,
            concurrency=2,
            run_id="run",
        )
        document = workload.execute(args, client)

        result = document["workloads"][0]
        self.assertEqual(result["summary"]["versions_written"], 12)
        self.assertEqual(result["summary"]["delete_markers_written"], 6)
        self.assertEqual(result["summary"]["versions_deleted"], 12)
        self.assertEqual(result["verification"]["observed_delete_markers"], 6)
        self.assertEqual(result["verification"]["remaining_versions"], 0)
        self.assertTrue(result["verification"]["passed"])
        self.assertEqual(client.versioning, "Enabled")

    def test_churn_reports_batch_delete_errors(self):
        client = FakeS3()
        client.fail_delete_keys.add("perf/runs/run/churn/00000000")
        args = make_args(
            "churn",
            churn_keys=1,
            churn_cycles=1,
            versions_per_cycle=1,
            object_size=4,
            batch_size=1,
            concurrency=1,
            run_id="run",
        )
        with self.assertRaises(workload.WorkloadError):
            workload.execute(args, client)

    def test_churn_can_require_existing_versioning(self):
        client = FakeS3()
        args = make_args(
            "churn",
            churn_keys=1,
            churn_cycles=1,
            versions_per_cycle=1,
            object_size=4,
            batch_size=1,
            concurrency=1,
            enable_versioning=False,
            run_id="run",
        )
        with self.assertRaises(workload.WorkloadError):
            workload.execute(args, client)

    def test_churn_cycles_must_be_positive(self):
        args = make_args("churn", churn_cycles=0)
        with self.assertRaises(workload.WorkloadError):
            workload.validate(args)


class DocumentTests(unittest.TestCase):
    def test_endpoint_is_omitted_by_default(self):
        document = workload.execute(make_args("list", seed_objects=1, page_size=1, object_size=4), FakeS3())
        self.assertNotIn("target", document)

    def test_endpoint_is_included_on_request(self):
        document = workload.execute(
            make_args("list", seed_objects=1, page_size=1, object_size=4, include_endpoint=True), FakeS3()
        )
        self.assertEqual(document["target"], {"endpoint": "http://example.invalid"})

    def test_all_workloads_run_in_order(self):
        client = FakeS3()
        args = make_args(
            "all",
            seed_objects=3,
            page_size=2,
            object_size=4,
            seed_concurrency=2,
            batch_size=2,
            concurrency=1,
            uploads=1,
            parts=1,
            part_size=1024,
            churn_keys=2,
            churn_cycles=1,
            versions_per_cycle=1,
            run_id="run",
        )
        document = workload.execute(args, client)
        self.assertEqual(
            [item["name"] for item in document["workloads"]], ["list", "delete", "multipart", "churn"]
        )
        self.assertTrue(all(item["verification"]["passed"] for item in document["workloads"]))

    def test_write_document_replaces_the_target_atomically(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "result.json"
            workload.write_document(str(path), {"schema_version": 1})
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"schema_version": 1})
            self.assertFalse(path.with_suffix(".json.tmp").exists())


class MainTests(unittest.TestCase):
    def test_failure_writes_a_failed_document_and_returns_one(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "result.json"
            argv = ["list", "--endpoint", "http://example.invalid", "--bucket", "bucket", "--output", str(path)]
            with mock.patch.object(workload, "make_client", return_value=FakeS3()), mock.patch.object(
                workload, "execute", side_effect=workload.WorkloadError("injected failure")
            ):
                self.assertEqual(workload.main(argv), 1)
            document = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(document["status"], "failed")
            self.assertEqual(document["error"]["type"], "WorkloadError")
            self.assertEqual(document["error"]["message"], "injected failure")

    def test_success_marks_the_document_passed(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "result.json"
            argv = [
                "list",
                "--endpoint",
                "http://example.invalid",
                "--bucket",
                "bucket",
                "--output",
                str(path),
                "--seed-objects",
                "1",
                "--page-size",
                "1",
                "--object-size",
                "4",
            ]
            with mock.patch.object(workload, "make_client", return_value=FakeS3()):
                self.assertEqual(workload.main(argv), 0)
            document = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(document["status"], "passed")
            self.assertEqual(document["workloads"][0]["summary"]["objects"], 1)


if __name__ == "__main__":
    unittest.main()
