#!/usr/bin/env python3
"""Read one CHAOS-01 append observation from an isolated RustFS test node."""

import argparse
import json
import os
from pathlib import Path
import re
import stat
import sys
from uuid import UUID


COMMON = {"bucket", "key", "event"}
IDENTITY = {"bucketInstanceId", "objectId"}
FIELDS = {
    "incomplete": {"offsetBytes", "declaredBytes", "receivedBytes"},
    "seal": IDENTITY | {"attemptId", "segmentId", "encryptionVariant", "nonceOrKeyFingerprint", "offsetBytes"},
    "deepHeal": IDENTITY | {"attemptId", "baseAttemptId", "offsetBytes"},
    "checkpoint": IDENTITY | {"rawEtag", "committedAttemptIds", "stagingShardsRemaining", "logicalSize"},
}
SEGMENT_BYTES = 4096
MAX_EVENT_BYTES = 16384


def require(condition):
    if not condition:
        raise ValueError("invalid append evidence")


def identifier(value):
    require(isinstance(value, str))
    parsed = UUID(value)
    require(parsed.int and str(parsed) == value)
    return value


def unique_object(pairs):
    record = dict(pairs)
    require(len(record) == len(pairs))
    return record


def events_for(directory, node, bucket, key):
    path = Path(directory)
    require(path.is_absolute() and ".." not in path.parts and path.name == node and node)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        require(stat.S_IMODE(os.fstat(fd).st_mode) == 0o700)
        # The two encryption variants share a node. Never join their evidence.
        for name in os.listdir(fd):
            require(name.endswith(".json"))
            identifier(name[:-5])
            event_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
            with os.fdopen(event_fd, "rb") as stream:
                info = os.fstat(stream.fileno())
                require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1)
                raw = stream.read(MAX_EVENT_BYTES + 1)
            require(len(raw) <= MAX_EVENT_BYTES)
            event = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_object)
            require(isinstance(event, dict) and isinstance(event.get("bucket"), str) and isinstance(event.get("key"), str))
            if (event["bucket"], event["key"]) == (bucket, key):
                yield event
    finally:
        os.close(fd)


def number(event, field, expected):
    # JSON booleans and floats compare equal to Python integers.
    require(type(event[field]) is int and event[field] == expected)


def observe(directory, node, bucket, key):
    match = re.fullmatch(r"chaos01/run-([0-9a-f-]+)-([01])\.bin", key)
    require(bucket.startswith("s3c-run") and bucket.endswith("--x-s3") and match)
    identifier(match[1])
    variant = ("sse-s3", "sse-kms")[int(match[2])]
    seals = {}
    proofs = {}
    for event in events_for(directory, node, bucket, key):
        kind = event.get("event")
        require(kind in FIELDS and set(event) == COMMON | FIELDS[kind])
        if kind == "seal":
            segment = event["segmentId"]
            require(type(segment) is int and segment in range(3) and segment not in seals)
            seals[segment] = event
        else:
            require(kind not in proofs)
            proofs[kind] = event
    require(len(seals) == 3 and set(proofs) == {"incomplete", "deepHeal", "checkpoint"})

    reset = proofs["incomplete"]
    number(reset, "offsetBytes", SEGMENT_BYTES)
    number(reset, "declaredBytes", 2048)
    number(reset, "receivedBytes", 512)

    checkpoint = proofs["checkpoint"]
    bucket_id = identifier(checkpoint["bucketInstanceId"])
    object_id = identifier(checkpoint["objectId"])
    require(isinstance(checkpoint["rawEtag"], str) and re.fullmatch(r'"[!#-~]+"', checkpoint["rawEtag"]))
    number(checkpoint, "logicalSize", 3 * SEGMENT_BYTES)
    number(checkpoint, "stagingShardsRemaining", 0)
    heal = proofs["deepHeal"]
    for event in [heal, *seals.values()]:
        require(event["bucketInstanceId"] == bucket_id and event["objectId"] == object_id)

    # Files arrive out of order. Only the durable checkpoint can attest to
    # which attempts committed, and in what order.
    ids = [identifier(seals[i]["attemptId"]) for i in range(3)]
    require(len({bucket_id, object_id, *ids}) == 5 and checkpoint["committedAttemptIds"] == ids)
    number(heal, "offsetBytes", SEGMENT_BYTES)
    require(heal["baseAttemptId"] == ids[0] and heal["attemptId"] == ids[1])
    fingerprints = set()
    attempts = []
    for i, attempt_id in enumerate(ids):
        seal = seals[i]
        number(seal, "offsetBytes", i * SEGMENT_BYTES)
        require(seal["encryptionVariant"] == variant)
        fingerprint = seal["nonceOrKeyFingerprint"]
        require(isinstance(fingerprint, str) and re.fullmatch(r"[0-9a-f]{64}", fingerprint))
        require(fingerprint not in fingerprints)
        fingerprints.add(fingerprint)
        attempts.append({
            "attemptId": attempt_id,
            "encryptionVariant": variant,
            "nonceOrKeyFingerprint": fingerprint,
            "offsetBytes": seal["offsetBytes"],
            "committed": True,
        })

    return {
        "bucket": bucket,
        "key": key,
        "rawEtag": checkpoint["rawEtag"],
        "bucketInstanceId": bucket_id,
        "objectId": object_id,
        "healOverlay": True,
        "stagingShardsRemaining": checkpoint["stagingShardsRemaining"],
        "resetBeforeEncryption": True,
        "encryptionAttempts": attempts,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace-dir", default=os.environ.get("RUSTFS_EXPRESS_CHAOS_TRACE_DIR"))
    args = parser.parse_args()
    try:
        result = observe(
            args.trace_dir, os.environ["S3CHAOS_NODE"], os.environ["S3CHAOS_BUCKET"], os.environ["S3CHAOS_KEY"]
        )
    except (KeyError, OSError, ValueError, TypeError, RecursionError):
        print("CHAOS-01 append evidence is missing or invalid", file=sys.stderr)
        return 1
    print(json.dumps(result, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
