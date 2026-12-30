"""Regression checks for benchmark evidence and drift verdicts."""

import base64
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit
from uuid import UUID
from types import SimpleNamespace

import delete_recovery_perf as perf


class AdminV5Tests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        patcher = patch.object(perf.harness, "ROOT", Path(root.name))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.job = {
            "name": "healJobs/00000000-0000-4000-8000-000000000001",
            "etag": '"' + "f" * 64 + '"', "bucket": "assets", "prefix": "dir/%2F + 雪/",
            "progress": {"state": "ACCEPTED"},
        }

    @staticmethod
    def response(value):
        return 200, json.dumps(value).encode()

    def test_bucket_versioning_signs_the_serialized_xml_checksum(self):
        client = perf.harness.S3(19010)
        with patch.object(client, "request") as request:
            for state in ("Enabled", "Suspended"):
                client.versioning("assets", state)
                method, path, xml, headers, expected = request.call_args.args
                self.assertEqual((method, path, expected), ("PUT", "assets?versioning", 200))
                self.assertIn(f"<Status>{state}</Status>".encode(), xml)
                self.assertEqual(base64.b64decode(headers["Content-MD5"], validate=True),
                                 hashlib.md5(xml, usedforsecurity=False).digest())

    def test_storage_uses_v5_and_only_explicit_old_baselines_use_v3(self):
        disk = {"api_calls": {}, "last_minute": {"discover_delete_transactions": {"count": 1, "acc_time_ns": 5}}}
        admin = Mock()
        admin.request.return_value = self.response({"disks": [disk] * 4})
        totals, completed = perf.operation_snapshot(admin)
        admin.request.assert_called_once_with("GET", "rustfs/admin/v5/storage?view=DETAIL", expected=200)
        self.assertEqual(completed, [1] * 4)
        self.assertEqual(totals["discover_delete_transactions"], {"count": 4, "ns": 20})
        perf.operation_snapshot(admin, legacy_baseline=True)
        admin.request.assert_called_with("GET", "rustfs/admin/v3/storageinfo", expected=200)
        admin.request.reset_mock()
        admin.request.return_value = self.response({"disks": [disk] * 3})
        with self.assertRaisesRegex(AssertionError, "four complete"):
            perf.operation_snapshot(admin)
        admin.request.assert_called_once_with("GET", "rustfs/admin/v5/storage?view=DETAIL", expected=200)

    def test_heal_signs_literal_prefix_and_paginates_only_the_final_report(self):
        admin = Mock()
        page = {**self.job, "progress": {"state": "SUCCEEDED", "completed": "1"}, "deleteRecoveryDryRunDiscovered": "2"}
        admin.request.side_effect = [
            self.response(self.job),
            self.response({**self.job, "progress": {"state": "RUNNING"}, "nextPageToken": "earlier"}),
            self.response({**page, "items": [{"field": "items[0]"}], "nextPageToken": "next_1"}),
            self.response({**page, "items": [{"field": "items[1]"}]}),
        ]
        with patch.object(perf.harness.time, "sleep"):
            result = perf.harness.admin_heal(admin, "assets", dry_run=True, remove=True,
                                             key=self.job["prefix"], recursive=True)
        self.assertEqual(result["deleteRecoveryDryRunDiscovered"], "2")
        self.assertEqual(result["items"], [{"field": "items[0]"}, {"field": "items[1]"}])
        create, *polls = admin.request.call_args_list
        self.assertEqual(create.args[0], "POST")
        url = urlsplit(create.args[1])
        self.assertEqual(url.path, "rustfs/admin/v5/healJobs")
        self.assertEqual(UUID(parse_qs(url.query)["requestId"][0]).version, 4)
        request = json.loads(create.args[2])
        self.assertEqual(request["prefix"], self.job["prefix"])
        self.assertTrue(all(request["options"][key] for key in ("recursive", "dryRun", "remove")))
        endpoint = "rustfs/admin/v5/" + self.job["name"] + "?pageSize=500"
        self.assertEqual([call.args for call in polls], [("GET", endpoint), ("GET", endpoint),
                                                       ("GET", endpoint + "&pageToken=next_1")])

    def test_unexpected_state_scope_generation_and_cursor_cannot_pass(self):
        good = {**self.job, "progress": {"state": "SUCCEEDED"}, "items": []}
        invalid = [{"progress": {"state": state}} for state in ("FAILED", "PARTIAL", "CANCELLED", "unknown")]
        invalid += [{"prefix": "dir/"}, {"bucket": "other"}, {"etag": '"different"'}, {"nextPageToken": "loop"}]
        for change in invalid:
            with self.subTest(change=change):
                admin = Mock()
                page = self.response({**good, **change})
                admin.request.side_effect = [self.response(self.job), page, page]
                with self.assertRaises(AssertionError):
                    perf.harness.admin_heal(admin, "assets", key=self.job["prefix"])
        for name in ("healJobs/../storage", "healJobs/not-a-uuid", self.job["name"] + "?view=DETAIL"):
            admin = Mock()
            admin.request.return_value = self.response({**self.job, "name": name})
            with self.assertRaises(AssertionError):
                perf.harness.admin_heal(admin, "assets", key=self.job["prefix"])
            self.assertEqual(admin.request.call_count, 1)

    def test_discard_is_bound_to_the_exact_inspection_and_replays_only_the_same_request(self):
        client, admin = Mock(), Mock()
        client.get.return_value = b"new current object"
        keys = ["recreated", "discarded"]
        responses = [self.response({
            "sourceStatus": "scanned", "incompleteSources": 0, "source": {"drive": i},
            "candidates": [{"object": key} for key in keys], "nextCursor": str(i + 1) if i < 3 else None,
            "complete": i == 3,
        }) for i in range(4)]
        for key in keys:
            target = {"bucket": "assets", "object": key, "pool": 0, "set": 0, "complete": True}
            preview = self.response({**target, "participants": [1, 2, 3, 4], "transactions": [{}],
                                     "name": "deleteResidues/" + key, "reason": "discard_eligible",
                                     "fingerprint": "a" * 64, "etag": '"' + "a" * 64 + '"'})
            responses.extend([preview, preview])
            if key == keys[0]:
                responses.append((412, b""))
            else:
                responses.extend([self.response({"reclaimed": 1})] * 2 + [(404, b"")])
            responses.append(self.response({**target, "transactions": []}))
        admin.request.side_effect = responses
        perf.harness.verify_delete_residue_api(client, admin, "assets", keys)
        calls = admin.request.call_args_list
        root = "rustfs/admin/v5/"
        self.assertTrue(all(call.args[1].startswith(root) for call in calls))
        self.assertEqual(calls[0].args[1], root + "deleteResidues?view=DETAIL&bucket=assets&limit=1")
        self.assertTrue(calls[1].args[1].endswith("&cursor=1"))
        self.assertTrue(calls[4].args[1].startswith(root + "deleteResidueInspection?"))
        actions = [call for call in calls if call.args[0] == "POST"]
        self.assertEqual([call.kwargs["expected"] for call in actions], [412, 200, 200, 404])
        self.assertEqual([call.args[1] for call in actions],
                         [root + "deleteResidues/" + key + ":discard?view=DETAIL" for key in [keys[0]] + [keys[1]] * 3])
        bodies = [json.loads(call.args[2]) for call in actions]
        self.assertEqual(bodies[1], bodies[2])
        self.assertNotEqual(bodies[2]["requestId"], bodies[3]["requestId"])
        for body in bodies:
            self.assertEqual(set(body), {"requestId", "expectedFingerprint"})
            self.assertEqual(UUID(body["requestId"]).version, 4)
            self.assertEqual(body["expectedFingerprint"], "a" * 64)


class EvidenceTests(unittest.TestCase):
    def test_only_empty_directory_trees_are_not_payload_residue(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "key"
            (root / "transaction").mkdir(parents=True)
            self.assertFalse(perf.harness.has_retained_content(root))
            proof = root / "transaction" / "xl.meta.bkp"
            proof.write_bytes(b"backup")
            self.assertTrue(perf.harness.has_retained_content(root))
            proof.unlink()
            payload = root / "unknown-entry"
            payload.write_bytes(b"payload")
            self.assertTrue(perf.harness.has_retained_content(root))

    def test_symlinks_cannot_be_mistaken_for_empty_directories(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "key"
            root.mkdir()
            (root / "link").symlink_to(Path(directory) / "missing-target")
            self.assertTrue(perf.harness.has_retained_content(root))

    def test_clean_restart_rejects_forced_exit_or_oom(self):
        for state in ({"ExitCode": 137, "OOMKilled": False}, {"ExitCode": 0, "OOMKilled": True}):
            cluster = perf.harness.Cluster.__new__(perf.harness.Cluster)
            cluster.names = ["owned-test-server"]
            with patch.object(perf.harness, "docker", side_effect=[SimpleNamespace(), SimpleNamespace(stdout=json.dumps(state).encode())]):
                with self.assertRaises(AssertionError):
                    cluster.stop_clean()

    def test_port_ranges_fit_without_overlapping(self):
        ports = perf.harness.valid_port_ranges
        self.assertTrue(ports(65532, 19010, nodes=4))
        self.assertTrue(ports(19010, 19014, nodes=4))
        self.assertFalse(ports(19010, 19013, nodes=4))
        self.assertFalse(ports(65533, 19010, nodes=4))

    def test_replacing_legacy_node_publishes_its_admin_port(self):
        harness = perf.harness
        with tempfile.TemporaryDirectory() as directory, patch.multiple(
                harness, ROOT=Path(directory), PREFIX="test", IMAGE="image", PORT=19010, ADMIN_PORT=19110):
            cluster = harness.Cluster("mixed", nodes=2, binary_by_node={1: "baseline"})
            cluster.container_args[1] = ["run", "-d", "-p", "127.0.0.1:19011:9000"]
            baseline = cluster.node_run_args(1, "baseline")
            self.assertEqual(baseline, [*cluster.container_args[1], "image", "/binaries/baseline"])
            self.assertIs(cluster.admin_client(1), cluster.clients[1])

            with patch.object(harness, "docker") as docker, patch.object(cluster, "ready") as ready:
                cluster.replace_node(1, "candidate")
                docker.assert_called_with(*cluster.container_args[1],
                                          "-p", "127.0.0.1:19111:9001",
                                          "-e", "RUSTFS_CONSOLE_ADDRESS=0.0.0.0:9001",
                                          "-e", "RUSTFS_ADMIN_LEGACY_ON_S3=false",
                                          "image", "/binaries/candidate")
                ready.assert_called_once_with(indices=[1])
            self.assertEqual(cluster.admin_client(1).url, "http://127.0.0.1:19111")

            split_baseline = harness.Cluster("split", binary_by_node={0: "baseline"}, legacy_admin_binaries=())
            self.assertIs(split_baseline.admin_client(), split_baseline.admin_clients[0])

    def test_restart_waits_for_dedicated_admin_readiness(self):
        harness = perf.harness
        with tempfile.TemporaryDirectory() as directory, patch.multiple(
                harness, ROOT=Path(directory), PREFIX="test", PORT=19010, ADMIN_PORT=19110):
            cluster = harness.Cluster("restart")
            with patch.object(cluster.clients[0], "request", return_value=(200, b"")), patch.object(
                    cluster.admin_client(), "request", side_effect=[(503, b""), (200, b"")]) as admin, patch.object(
                    harness, "docker", return_value=SimpleNamespace(returncode=0, stdout=b"true")), patch.object(
                    harness.time, "sleep"):
                cluster.restart()
                self.assertEqual(admin.call_count, 2)
                admin.assert_called_with("GET", "health/ready", timeout=2, signed=False)

    def test_expired_operation_window_cannot_be_attributed_to_the_candidate(self):
        with self.assertRaisesRegex(ValueError, "expired"):
            perf.stage_delta({"prepare": {"count": 4, "ns": 100}}, {"prepare": {"count": 3, "ns": 90}})

    def test_operation_service_times_keep_their_units(self):
        self.assertEqual(perf.stage_delta({}, {"prepare": {"count": 4, "ns": 2_000_000}}),
                         {"prepare": {"calls": 4, "service_ms": 2.0}})

    def test_binary_identity_and_release_configuration_are_required(self):
        with tempfile.TemporaryDirectory() as directory:
            binary, receipt = Path(directory) / "binary", Path(directory) / "receipt.json"
            binary.write_bytes(b"candidate")
            value = {"binary_sha256": perf.binary_digest(binary), "source_head": "a" * 40,
                     "build": {"profile": "debug", "opt_level": 0}}
            receipt.write_text(json.dumps(value))
            with self.assertRaisesRegex(ValueError, "release"):
                perf.binary_receipt(binary, receipt)
            binary.write_bytes(b"different executable")
            with self.assertRaisesRegex(ValueError, "does not match"):
                perf.binary_receipt(binary, receipt)

    def test_control_or_candidate_drift_withholds_every_improvement_claim(self):
        for unstable in ("A2", "B2"):
            samples = self.samples()
            for sample in samples[unstable]:
                sample["wall_seconds"] *= 2
            result = perf.comparison_report(samples, 10)
            self.assertEqual(result["verdict"], "inconclusive")
            self.assertNotIn("wall_time_reduction_percent", result)

    def test_candidate_startup_timeout_withholds_improvement_claims(self):
        samples = self.samples()
        samples["B1"][0]["clean_restart"]["discovery_within_30_seconds"] = False
        result = perf.comparison_report(samples, 10)
        self.assertFalse(result["candidate_discovery_within_30_seconds"])
        self.assertEqual(result["verdict"], "inconclusive")
        self.assertNotIn("wall_time_reduction_percent", result)

    def test_stable_controls_allow_a_quantified_result(self):
        result = perf.comparison_report(self.samples(), 10)
        self.assertEqual(result["verdict"], "comparable")
        self.assertAlmostEqual(result["wall_time_reduction_percent"]["inline-batch"], 30)

    @staticmethod
    def samples():
        return {cohort: [{"case": case, "wall_seconds": value, "clean_restart": {"discovery_within_30_seconds": True}} for case in
                         ("inline-batch", "inline-single", "external-batch") for _ in range(3)]
                for cohort, value in (("A1", 10), ("B1", 7), ("B2", 7), ("A2", 10))}


if __name__ == "__main__":
    unittest.main()
