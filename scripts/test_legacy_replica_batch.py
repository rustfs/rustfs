# Copyright 2024 RustFS Team
# SPDX-License-Identifier: Apache-2.0

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
from uuid import UUID

from scripts import legacy_replica_batch as batch

SCOPE = {"endpoint": "https://source.example", "region": "us-east-1",
         "bucket": "source", "prefix": "", "arn": "arn"}
SOURCE = str(UUID(int=1))
TARGET = str(UUID(int=2))


def receipt(key, kind="tags"):
    return {"source_release": "1.0.0-beta.11", "body_size": 7, "key": key,
            "source": {"bucket": "source", "version_id": SOURCE},
            "target": {"bucket": "target", "version_id": TARGET}, "repair": {"kind": kind}}


def report(**fields):
    return {"source_version_id": SOURCE, "target_version_id": TARGET, "version_identity": "recorded_target_version",
            "tags": "target_version_assigned", **fields}


class BatchTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.folder = Path(temporary.name)
        self.state = self.folder / "job.sqlite"
        self.manifest = self.folder / "receipts.jsonl"
        self.client = Mock()
        self.client.inspect.return_value = report()

    def import_receipts(self, *receipts):
        self.manifest.write_text("".join(json.dumps(item) + "\n" for item in receipts))
        with batch.open_state(self.state, create=True) as db:
            batch.initialize(db, SCOPE, self.manifest)

    def test_resume_inventory_at_exact_pair_and_preserve_markers(self):
        self.import_receipts(receipt("first"), receipt("second"))
        self.client.list_page.side_effect = [
            {"IsTruncated": True, "NextKeyMarker": "first", "NextVersionIdMarker": SOURCE,
             "Versions": [{"Key": "first", "VersionId": SOURCE, "Size": 7}]},
            {"IsTruncated": False, "Versions": [{"Key": "second", "VersionId": SOURCE, "Size": 7}],
             "DeleteMarkers": [{"Key": "gone", "VersionId": SOURCE}]},
        ]
        with batch.open_state(self.state) as db:
            self.assertTrue(batch.scan_page(db, self.client, 1))
            with self.assertRaisesRegex(batch.BatchError, "complete the read-only preview"):
                batch.apply_batch(db, self.client, 1)
        with batch.open_state(self.state) as db:
            self.assertFalse(batch.scan_page(db, self.client, 1))
            self.assertEqual(self.client.list_page.call_args.args, (("first", SOURCE), 1))
            self.assertEqual(db.execute("SELECT COUNT(*) FROM versions").fetchone()[0], 3)
            self.assertEqual(batch.summarize_actions(db), {"ready": {"count": 2, "payload_bytes_per_copy": 14}})
            self.assertEqual(self.client.inspect.call_count, 2)
            self.assertTrue(all(len(call.args) == 2 for call in self.client.inspect.call_args_list))

    def test_interruption_after_request_keeps_in_progress_and_replay_is_bounded(self):
        self.import_receipts(receipt("first"), receipt("second"))
        self.client.list_page.return_value = {"IsTruncated": False, "Versions": [
            {"Key": key, "VersionId": SOURCE, "Size": 7} for key in ("first", "second")
        ]}
        with batch.open_state(self.state) as db:
            batch.scan_page(db, self.client, 10)
            self.client.inspect.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                batch.apply_batch(db, self.client, 1)
            self.assertEqual(db.execute("SELECT status FROM actions WHERE id=1").fetchone()[0], "in_progress")
        with batch.open_state(self.state) as db:
            self.client.inspect.side_effect = None
            self.client.inspect.return_value = report(audited_repair="repaired")
            batch.apply_batch(db, self.client, 1)
            self.assertEqual(self.client.inspect.call_args.args[0], "first")
            batch.apply_batch(db, self.client, 1)
            self.assertEqual(self.client.inspect.call_args.args[0], "second")
            self.assertEqual(batch.summarize_actions(db)["verified"]["count"], 2)
            calls = self.client.inspect.call_count
            batch.apply_batch(db, self.client, 10)
            self.assertEqual(self.client.inspect.call_count, calls)

    def test_reject_wrong_mapping_and_preserve_protected_crc32_and_legitimate_field(self):
        checksum = {"algorithm": "crc32", "protocol": "match", "user_metadata": "possible_legacy_artifact"}
        action = {"kind": "crc32", "target_version_id": TARGET}
        self.assertEqual(batch.action_preview(action, report(checksums=[checksum]))[0], "ready")
        self.assertEqual(batch.action_preview(action, report(target_object_lock_active=True, checksums=[checksum]))[0], "protected")
        self.assertEqual(batch.action_preview(action, report(target_version_id=SOURCE, checksums=[checksum]))[0], "manual")
        self.assertEqual(batch.action_preview(action, report(checksums=[dict(checksum, user_metadata="preserve_same_name")]))[0], "manual")

    def test_invalid_receipts_rollback_and_scope_cannot_change(self):
        with self.assertRaisesRegex(batch.BatchError, "duplicate evidence"):
            self.import_receipts(receipt("first"), receipt("first"))
        self.import_receipts(receipt("first"))
        with batch.open_state(self.state) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM actions").fetchone()[0], 1)
            with self.assertRaisesRegex(batch.BatchError, "differs"):
                batch.initialize(db, dict(SCOPE, arn="another-target"), None)
            self.manifest.write_text(json.dumps(receipt("different")) + "\n")
            with self.assertRaisesRegex(batch.BatchError, "receipt file differs"):
                batch.initialize(db, SCOPE, self.manifest)

    def test_transient_preview_rolls_back_page_and_transport_failure_can_retry(self):
        self.import_receipts(receipt("first"))
        self.client.list_page.return_value = {"IsTruncated": False, "Versions": [{"Key": "first", "VersionId": SOURCE, "Size": 7}]}
        self.client.inspect.side_effect = batch.RequestError("http_503", True)
        with batch.open_state(self.state) as db:
            with self.assertRaisesRegex(batch.RequestError, "http_503"):
                batch.scan_page(db, self.client, 10)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM versions").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT scan_complete FROM job").fetchone()[0], 0)
            self.client.inspect.side_effect = None
            batch.scan_page(db, self.client, 10)
            self.client.inspect.return_value = report(version_identity="target_unavailable", target_version_id=None)
            self.assertTrue(batch.apply_batch(db, self.client, 1))
            self.assertEqual(batch.summarize_actions(db)["retry"]["count"], 1)


if __name__ == "__main__":
    unittest.main()
