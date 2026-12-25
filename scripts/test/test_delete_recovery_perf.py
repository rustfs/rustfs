"""Regression checks for benchmark evidence and drift verdicts."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import delete_recovery_perf as perf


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
