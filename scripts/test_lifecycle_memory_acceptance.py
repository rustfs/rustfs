#!/usr/bin/env python3
"""Unit tests for the operator-run lifecycle memory acceptance helpers."""

import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import lifecycle_memory_acceptance as acceptance


class EndpointTests(unittest.TestCase):
    def test_accepts_loopback_ipv4_with_explicit_port(self):
        self.assertEqual(acceptance.parse_endpoint("http://127.0.0.1:9000"), "http://127.0.0.1:9000")

    def test_accepts_loopback_ipv6_with_explicit_port(self):
        self.assertEqual(acceptance.parse_endpoint("http://[::1]:9000"), "http://[::1]:9000")

    def test_rejects_non_loopback_and_ambiguous_endpoints(self):
        for value in (
            "https://127.0.0.1:9000",
            "http://localhost:9000",
            "http://127.0.0.1",
            "http://127.0.0.1:9000/path",
            "http://127.0.0.1:9000?query=1",
        ):
            with self.subTest(value=value), self.assertRaises(acceptance.AcceptanceError):
                acceptance.parse_endpoint(value)


class MetricParsingTests(unittest.TestCase):
    def test_parses_cgroup_memory_stat(self):
        values = acceptance.parse_memory_stat("anon 4096\nfile 8192\nnot-a-number x\n")
        self.assertEqual(values, {"anon": 4096, "file": 8192})

    def test_parses_allocator_gauges_with_labels_and_timestamps(self):
        text = "\n".join(
            [
                "# HELP ignored",
                'rustfs_memory_allocator_allocated_bytes{backend="mimalloc",instance="172.17.0.2"} 1048576 99',
                'rustfs_memory_allocator_allocated_bytes_available{backend="mimalloc",instance="172.17.0.2"} 1 99',
                'rustfs_memory_allocator_reserved_bytes{backend="mimalloc",instance="172.17.0.3"} 999 99',
            ]
        )
        values = acceptance.parse_allocator_metrics(text, "172.17.0.2")
        self.assertEqual(values, {"allocated": 1048576.0, "allocated_available": 1.0})

    def test_owner_marker_binds_run_id(self):
        body = acceptance.owner_body("abc123")
        self.assertEqual(json.loads(body)["run_id"], "abc123")
        self.assertEqual(json.loads(body)["schema"], acceptance.SCHEMA)


class SummaryTests(unittest.TestCase):
    def test_summarizes_baseline_cycles_and_idle(self):
        samples = [
            {"phase": "baseline", "cycle": 0, "anon": 100, "allocated": 10},
            {"phase": "settle", "cycle": 1, "anon": 150, "allocated": 20},
            {"phase": "settle", "cycle": 2, "anon": 200, "allocated": 30},
            {"phase": "idle", "cycle": 2, "anon": 180, "allocated": 25},
            {"phase": "idle", "cycle": 2, "anon": 175, "allocated": 24},
        ]
        summary = acceptance.summarize(samples, 2, 60)
        self.assertEqual(summary["baseline_anon"], 100)
        self.assertEqual(summary["cycle_end_anon"], {"1": 150, "2": 200})
        self.assertEqual(summary["final_idle_anon"], 175)
        self.assertEqual(summary["peak_anon"], 200)
        self.assertEqual(summary["final_idle_allocated"], 24)
        self.assertEqual(summary["idle_seconds"], 60)


if __name__ == "__main__":
    unittest.main()
