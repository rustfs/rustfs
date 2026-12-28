#!/usr/bin/env python3
"""Exercise the CHAOS-01 observation hook with private, local trace files."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from uuid import UUID

if __package__:
    from . import express_append_observe as hook
else:
    import express_append_observe as hook


NODE = "spot-1"
BUCKET = "s3c-run74ca3f39a--use1-az4--x-s3"
PREFIX = "chaos01/run-74ca3f39-a5fc-4d1e-a9d0-071298123422-"
KEY = PREFIX + "0.bin"
ETAG = '"a2bc124417d3913228cf6a4c9b7ef9fe"'


def uid(n):
    return str(UUID(int=n))


def trace(index=0):
    scope = dict(bucket=BUCKET, key=PREFIX + str(index) + ".bin")
    identity = dict(scope, bucketInstanceId=uid(1), objectId=uid(2 + index))
    ids = [uid(10 + i + 3 * index) for i in range(3)]
    return [
        dict(scope, event="incomplete", offsetBytes=4096, declaredBytes=2048, receivedBytes=512),
        *[
            dict(identity, event="seal", attemptId=attempt, segmentId=i, offsetBytes=4096 * i,
                 encryptionVariant=("sse-s3", "sse-kms")[index], nonceOrKeyFingerprint=f"{1 + i + 3 * index:064x}")
            for i, attempt in enumerate(ids)
        ],
        dict(identity, event="deepHeal", offsetBytes=4096, baseAttemptId=ids[0], attemptId=ids[1]),
        dict(identity, event="checkpoint", rawEtag=ETAG, committedAttemptIds=ids, logicalSize=12288,
             stagingShardsRemaining=0),
    ]


class AppendObserverTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.directory = Path(root.name) / NODE
        self.directory.mkdir(mode=0o700)

    def write(self, events):
        for file in self.directory.iterdir():
            file.unlink()
        for i, event in enumerate(events):
            (self.directory / (uid(100 + i) + ".json")).write_text(json.dumps(event), encoding="utf-8")

    def invoke(self, index=0, use_arg=False):
        env = {"S3CHAOS_NODE": NODE, "S3CHAOS_BUCKET": BUCKET, "S3CHAOS_KEY": PREFIX + str(index) + ".bin"}
        command = [sys.executable, "-B", hook.__file__]
        if use_arg:
            command.extend(["--trace-dir", str(self.directory)])
        else:
            env["RUSTFS_EXPRESS_CHAOS_TRACE_DIR"] = str(self.directory)
        return subprocess.run(command, env=env, text=True, capture_output=True, timeout=5, check=False)

    def test_unordered_traces_are_bound_to_the_requested_key_and_checkpoint(self):
        self.write(list(reversed(trace(0) + trace(1))))
        for index in [0, 1]:
            result = self.invoke(index, use_arg=bool(index))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stderr, "")
            self.assertEqual(json.loads(result.stdout), {
                "bucket": BUCKET, "key": PREFIX + str(index) + ".bin",
                "bucketInstanceId": uid(1), "objectId": uid(2 + index), "rawEtag": ETAG,
                "resetBeforeEncryption": True, "healOverlay": True, "stagingShardsRemaining": 0,
                "encryptionAttempts": [
                    {"attemptId": uid(10 + i + 3 * index), "offsetBytes": i * 4096,
                     "encryptionVariant": ("sse-s3", "sse-kms")[index],
                     "nonceOrKeyFingerprint": f"{1 + i + 3 * index:064x}", "committed": True}
                    for i in range(3)
                ],
            })

    def test_each_event_is_required_exactly_once(self):
        complete = trace()
        for i, event in enumerate(complete):
            for events in [complete[:i] + complete[i + 1:], complete + [event]]:
                with self.subTest(event=i, count=len(events)):
                    self.write(events)
                    with self.assertRaises(ValueError):
                        hook.observe(self.directory, NODE, BUCKET, KEY)

    def test_mismatched_or_incomplete_proofs_are_rejected(self):
        for i, field, value in [
            (0, "bucket", "other"), (0, "key", PREFIX + "1.bin"), (0, "declaredBytes", 512),
            (0, "receivedBytes", 0), (0, "receivedBytes", 513), (0, "offsetBytes", 8192),
            (1, "segmentId", False), (2, "segmentId", 0), (3, "segmentId", 3),
            (1, "offsetBytes", 1), (3, "offsetBytes", 4096), (2, "encryptionVariant", "sse-kms"),
            (2, "nonceOrKeyFingerprint", "g" * 64), (2, "nonceOrKeyFingerprint", f"{1:064x}"),
            (2, "objectId", uid(42)), (3, "bucketInstanceId", uid(42)), (3, "attemptId", uid(11)),
            (4, "attemptId", uid(12)), (4, "baseAttemptId", uid(11)), (4, "offsetBytes", 0),
            (4, "objectId", uid(42)), (5, "bucketInstanceId", uid(42)), (5, "rawEtag", "unquoted"),
            (5, "committedAttemptIds", [uid(10), uid(12), uid(11)]), (5, "logicalSize", 8192),
            (5, "stagingShardsRemaining", 1), (5, "stagingShardsRemaining", False),
        ]:
            with self.subTest(event=i, field=field, value=value):
                events = trace()
                events[i][field] = value
                self.write(events)
                with self.assertRaises(ValueError):
                    hook.observe(self.directory, NODE, BUCKET, KEY)

    def test_unscoped_or_public_directory_is_rejected(self):
        self.write(trace())
        with self.assertRaises(ValueError):
            hook.observe(self.directory, "other-node", BUCKET, KEY)
        with self.assertRaises(ValueError):
            hook.observe(NODE, NODE, BUCKET, KEY)
        self.directory.chmod(0o755)
        with self.assertRaises(ValueError):
            hook.observe(self.directory, NODE, BUCKET, KEY)

    def test_misnamed_or_linked_event_is_rejected(self):
        self.write(trace())
        event = self.directory / (uid(100) + ".json")
        other = event.rename(self.directory / "unscoped.json")
        with self.assertRaises(ValueError):
            hook.observe(self.directory, NODE, BUCKET, KEY)
        other = other.rename(self.directory.parent / "outside.json")
        event.symlink_to(other)
        with self.assertRaises(OSError):
            hook.observe(self.directory, NODE, BUCKET, KEY)

    def test_malformed_or_unexpected_evidence_does_not_leak(self):
        self.write(trace())
        file = self.directory / (uid(100) + ".json")
        for invalid in [
            '{"bad": "sensitive-test-value"',
            json.dumps(dict(trace()[0], extra="sensitive-test-value")),
            '{"event":"sensitive-test-value",' + json.dumps(trace()[0])[1:],
        ]:
            file.write_text(invalid, encoding="utf-8")
            result = self.invoke()
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("sensitive-test-value", result.stderr)
            self.assertNotIn(str(self.directory), result.stderr)


if __name__ == "__main__":
    unittest.main()
