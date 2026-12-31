# Copyright 2024 RustFS Team
# SPDX-License-Identifier: Apache-2.0

from hashlib import sha256
from http.client import BadStatusLine, IncompleteRead, RemoteDisconnected
from io import BytesIO, StringIO
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import MagicMock, Mock, patch
from urllib.error import HTTPError
from urllib.request import Request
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


def http_response(value, length=None):
    data = json.dumps(value).encode()
    response = MagicMock()
    response.__enter__.return_value = response
    response.read.return_value = data
    response.headers = {"Content-Length": str(len(data) if length is None else length)}
    return response


def http_denied(code):
    return HTTPError(SCOPE["endpoint"], code, "authorization failed", {}, BytesIO())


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

    def use_http_transport(self):
        transport = batch.Client.__new__(batch.Client)
        transport.opener = Mock()
        transport.timeout = 1
        transport.source_deployment_id = None
        request = Request(SCOPE["endpoint"])
        self.client.inspect.side_effect = lambda key, version, evidence=None: transport._read_report(request, version)
        return transport.opener.open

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

    def test_state_lock_excludes_a_second_controller_without_blocking_sqlite(self):
        with batch.open_state(self.state, create=True) as db:
            batch.initialize(db, SCOPE, None)
            with self.assertRaisesRegex(batch.BatchError, "already has an active process"):
                with batch.open_state(self.state):
                    self.fail("second controller opened the checkpoint")
        with batch.open_state(self.state) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM job").fetchone()[0], 1)

    def test_bind_old_checkpoint_verifies_endpoints_and_preserves_job_rows(self):
        self.import_receipts(receipt("first"))
        self.client.list_page.return_value = {
            "IsTruncated": True, "NextKeyMarker": "first", "NextVersionIdMarker": SOURCE,
            "Versions": [{"Key": "first", "VersionId": SOURCE}],
        }
        deployment = str(UUID(int=17))
        management = "https://admin.source.example"
        binding = Mock(admin_endpoint=management, source_deployment_id=deployment)
        with batch.open_state(self.state) as db:
            self.assertTrue(batch.scan_page(db, self.client, 1))
            tables = ("job", "versions", "actions")
            original = [list(map(tuple, db.execute(f"SELECT * FROM {table}"))) for table in tables]
            self.assertIsNone(batch.stored_admin(db))
            binding.verify_admin.side_effect = batch.BatchError("wrong management site")
            with self.assertRaisesRegex(batch.BatchError, "wrong management"):
                batch.bind_admin(db, binding)
            self.assertIsNone(batch.stored_admin(db))

            binding.verify_admin.side_effect = None
            batch.bind_admin(db, binding)
            self.assertEqual(batch.stored_admin(db), (management, deployment))

            binding.source_deployment_id = str(UUID(int=34))
            binding.verify_admin.reset_mock()
            with self.assertRaisesRegex(batch.BatchError, "differs from the stored binding"):
                batch.bind_admin(db, binding)
            binding.verify_admin.assert_not_called()
            self.assertEqual(batch.stored_admin(db), (management, deployment))
            self.assertEqual([list(map(tuple, db.execute(f"SELECT * FROM {table}"))) for table in tables], original)

    def test_new_and_unbound_jobs_cannot_use_the_data_listener_for_management(self):
        preview = ["preview", "--endpoint", SCOPE["endpoint"], "--bucket", SCOPE["bucket"], "--arn", SCOPE["arn"]]

        def refused(args, message):
            with patch("sys.argv", ["batch", "--state", str(self.state), *args]), \
                    patch("sys.stderr", new_callable=StringIO) as error, patch.object(batch, "Client") as client:
                self.assertEqual(batch.main(), 1)
                self.assertIn(message, error.getvalue())
                client.assert_not_called()

        refused(preview, "--admin-endpoint")
        self.import_receipts(receipt("first"))
        with batch.open_state(self.state) as db, db:
            batch.save_admin(db, (None, None))
        refused(preview, "bind-admin")
        refused(["apply"], "bind-admin")

    def test_signed_evidence_transport_uses_only_the_v5_management_origin(self):
        transport = batch.Client.__new__(batch.Client)
        transport.scope = SCOPE
        transport.admin_endpoint = "https://admin.source.example"
        transport.source_deployment_id = str(UUID(int=17))
        transport.session = Mock()
        transport.pace = Mock()
        transport._read_report = Mock()
        # The script-test runner has no AWS SDK. Inspect the actual requests
        # after substituting only the SDK request and signer.
        modules = {"botocore.auth": SimpleNamespace(S3SigV4Auth=Mock()),
                   "botocore.awsrequest": SimpleNamespace(AWSRequest=SimpleNamespace)}
        with patch.dict("sys.modules", modules):
            for data in (None, b"original receipt"):
                transport.inspect("a + b/%", SOURCE, data)
                request, version = transport._read_report.call_args.args
                self.assertEqual(version, SOURCE)
                self.assertEqual(request.get_method(), "GET" if data is None else "POST")
                self.assertEqual(request.full_url,
                                 "https://admin.source.example/rustfs/admin/media/v5/replicaRepair"
                                 f"?bucket=source&key=a%20%2B%20b%2F%25&arn=arn&sourceDeploymentId={transport.source_deployment_id}"
                                 f"&sourceVersionId={SOURCE}")
                self.assertEqual(request.data, data)
                if data is not None:
                    self.assertEqual(request.get_header(batch.EVIDENCE_DIGEST.capitalize()), sha256(data).hexdigest())

    def test_guarded_management_operations_omit_the_unchecked_legacy_version_parameter(self):
        transport = batch.Client.__new__(batch.Client)
        transport.scope = SCOPE
        transport.source_deployment_id = str(UUID(int=17))
        transport.admin_request = Mock()
        transport._read_report = Mock()
        transport.inspect("a + b", SOURCE)
        transport.inspect("a + b", SOURCE, b"original-receipt")
        method, preview, evidence = transport.admin_request.call_args_list[0].args
        self.assertEqual((method, evidence), ("GET", None))
        self.assertEqual(preview, {"bucket": SCOPE["bucket"], "key": "a + b", "arn": SCOPE["arn"],
                                   "sourceVersionId": SOURCE, "sourceDeploymentId": transport.source_deployment_id})
        self.assertEqual(transport.admin_request.call_args.args, ("POST", preview, b"original-receipt"))
        original = SimpleNamespace(url="https://source.example:443/bucket?versions", headers={})
        transport.sign_source_deployment(original)
        self.assertEqual(original.headers, {batch.EXPECTED_DEPLOYMENT: transport.source_deployment_id})
        redirected = SimpleNamespace(url="https://wrong.example/bucket?versions", headers={})
        with self.assertRaisesRegex(batch.BatchError, "changed origin"):
            transport.sign_source_deployment(redirected)
        self.assertEqual(redirected.headers, {})

    def test_misrouted_guarded_requests_leave_actions_ready(self):
        self.import_receipts(receipt("first"))
        self.client.list_page.return_value = {
            "IsTruncated": False, "Versions": [{"Key": "first", "VersionId": SOURCE}],
        }
        with batch.open_state(self.state) as db:
            batch.scan_page(db, self.client, 1)
            transport = batch.Client.__new__(batch.Client)
            transport.source_deployment_id = str(UUID(int=17))
            transport.opener = Mock()
            transport.timeout = 1
            self.client.inspect.side_effect = lambda key, version, evidence=None: transport._read_report(
                Request(SCOPE["endpoint"]), version)
            for code in (302, 400, 404, 409, 412):
                with self.subTest(code=code):
                    transport.opener.open.side_effect = http_denied(code)
                    with self.assertRaisesRegex(batch.BatchError, "guarded source management request rejected"):
                        batch.apply_batch(db, self.client, 1)
                    self.assertEqual(batch.summarize_actions(db), {"ready": {"count": 1, "payload_bytes_per_copy": 7}})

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

    def test_lost_reply_rechecks_exact_versions_without_resubmitting_completed_repairs(self):
        self.import_receipts(receipt("first"), receipt("second", "crc32"))
        self.client.list_page.return_value = {"IsTruncated": False, "Versions": [
            {"Key": key, "VersionId": SOURCE, "Size": 7} for key in ("first", "second")
        ]}
        with batch.open_state(self.state) as db:
            crc = {"algorithm": "crc32", "protocol": "match", "user_metadata": "possible_legacy_artifact"}
            self.client.inspect.side_effect = [report(), report(checksums=[crc])]
            batch.scan_page(db, self.client, 10)
            self.client.inspect.side_effect = batch.RequestError("http_503", True)
            self.assertTrue(batch.apply_batch(db, self.client, 2))
        with batch.open_state(self.state) as db:
            self.client.inspect.reset_mock()
            self.client.inspect.side_effect = [report(tags="equal"), report(checksums=[dict(crc, user_metadata="absent")])]
            self.assertFalse(batch.apply_batch(db, self.client, 2))
            self.assertEqual([call.args for call in self.client.inspect.call_args_list], [("first", SOURCE), ("second", SOURCE)])
            self.assertEqual(batch.summarize_actions(db)["already_consistent"]["count"], 2)

    def test_lost_reply_never_retries_a_changed_target_version(self):
        self.import_receipts(receipt("first"))
        self.client.list_page.return_value = {"IsTruncated": False, "Versions": [
            {"Key": "first", "VersionId": SOURCE, "Size": 7},
        ]}
        with batch.open_state(self.state) as db:
            batch.scan_page(db, self.client, 10)
            self.client.inspect.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                batch.apply_batch(db, self.client, 1)
            self.client.inspect.reset_mock()
            self.client.inspect.side_effect = [report(target_version_id=SOURCE)]
            self.assertFalse(batch.apply_batch(db, self.client, 1))
            self.client.inspect.assert_called_once_with("first", SOURCE)
            self.assertEqual(db.execute("SELECT detail FROM actions").fetchone()[0], "target_version_mapping_changed")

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

    def test_denied_inspection_rolls_back_the_page_and_keeps_the_cursor(self):
        self.import_receipts(receipt("first"), receipt("second"), receipt("third"))
        first_page = {
            "IsTruncated": True, "NextKeyMarker": "first", "NextVersionIdMarker": SOURCE,
            "Versions": [{"Key": "first", "VersionId": SOURCE}],
        }
        last_page = {"IsTruncated": False, "Versions": [
            {"Key": key, "VersionId": SOURCE} for key in ("second", "third")
        ]}
        self.client.list_page.return_value = first_page
        opening = self.use_http_transport()
        opening.return_value = http_response(report())
        with batch.open_state(self.state) as db:
            self.assertTrue(batch.scan_page(db, self.client, 2))
            self.client.list_page.return_value = last_page
            for code in (401, 403):
                with self.subTest(code=code):
                    opening.side_effect = [http_response(report()), http_denied(code)]
                    with self.assertRaisesRegex(batch.BatchError, f"HTTP {code}") as aborted:
                        batch.scan_page(db, self.client, 2)
                    self.assertNotIsInstance(aborted.exception, batch.RequestError)
                    self.assertEqual(tuple(db.execute("SELECT key_marker,version_marker,scan_complete FROM job").fetchone()),
                                     ("first", SOURCE, 0))
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM versions").fetchone()[0], 1)
                    statuses = [row[0] for row in db.execute("SELECT status FROM actions ORDER BY id")]
                    self.assertEqual(statuses, ["ready", "not_in_inventory", "not_in_inventory"])
            opening.side_effect = None
            self.assertFalse(batch.scan_page(db, self.client, 2))
            self.assertEqual(batch.summarize_actions(db)["ready"]["count"], 3)

    def test_denied_apply_preserves_the_action_and_stops_the_batch(self):
        self.import_receipts(receipt("first"), receipt("second"), receipt("third"))
        self.client.list_page.return_value = {"IsTruncated": False, "Versions": [
            {"Key": key, "VersionId": SOURCE} for key in ("first", "second", "third")
        ]}
        with batch.open_state(self.state) as db:
            batch.scan_page(db, self.client, 3)
            with db:
                db.execute("UPDATE actions SET status='retry', detail='http_503' WHERE object_key='second'")
            opening = self.use_http_transport()
            repaired = report(audited_repair="repaired")
            opening.side_effect = [http_response(repaired), http_denied(401)]
            with self.assertRaisesRegex(batch.BatchError, "HTTP 401"):
                batch.apply_batch(db, self.client, 3)
            self.assertEqual(opening.call_count, 2)
            opening.side_effect = [http_denied(403)]
            with self.assertRaisesRegex(batch.BatchError, "HTTP 403"):
                batch.apply_batch(db, self.client, 3)
            self.assertEqual(opening.call_count, 3)
            states = [tuple(row) for row in db.execute("SELECT status,detail FROM actions ORDER BY id")]
            self.assertEqual(states, [("verified", "server_verified_exact_version"), ("retry", "http_503"),
                                      ("ready", "target_version_assigned")])
            opening.side_effect = [http_response(report()), http_response(repaired), http_response(repaired)]
            self.assertFalse(batch.apply_batch(db, self.client, 3))
            self.assertEqual(batch.summarize_actions(db)["verified"]["count"], 3)

    def test_incomplete_or_invalid_http_replies_remain_retryable(self):
        self.import_receipts(receipt("first"))
        self.client.list_page.return_value = {"IsTruncated": False, "Versions": [{"Key": "first", "VersionId": SOURCE}]}
        with batch.open_state(self.state) as db:
            batch.scan_page(db, self.client, 2)
            opening = self.use_http_transport()
            for error in (RemoteDisconnected(), IncompleteRead(b'{"partial":', 5), BadStatusLine("invalid")):
                with self.subTest(error=type(error).__name__):
                    opening.side_effect = error
                    self.assertTrue(batch.apply_batch(db, self.client, 1))
                    state, detail = db.execute("SELECT status,detail FROM actions").fetchone()
                    self.assertEqual((state, detail), ("retry", "invalid_response_or_transport_error"))
            opening.side_effect = None
            opening.return_value = http_response(report(audited_repair="repaired"), length=1000)
            self.assertTrue(batch.apply_batch(db, self.client, 1))
            opening.return_value = http_response(report(audited_repair="repaired"))
            self.assertFalse(batch.apply_batch(db, self.client, 1))
            self.assertEqual(batch.summarize_actions(db)["verified"]["count"], 1)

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
