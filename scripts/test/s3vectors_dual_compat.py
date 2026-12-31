#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Dual-target (RustFS vs AWS) S3 Vectors compatibility & ListVectors sample runner.

Reference model: botocore `2025-07-15` (`d35cf0069c50e5234db964ba441221409cfa79f9`).
Uses the exact same SplitMix64 deterministic vector & large-metadata record generator as
`rustfs/src/app/vector_usecase/tests/compat_harness/datasets.rs`.

Drivers:
  --driver sigv4    Pure-stdlib Python 3.11+ SigV4 REST-JSON client covering all 22 active ops
  --driver boto3    Native boto3 `s3vectors` client (with optional SigV4 fallback for older botocore)
  --driver aws-cli  Subprocess `aws s3vectors` CLI runner (with optional SigV4 fallback for newer ops)
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import datetime as dt
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

PINNED_BOTOCORE_COMMIT = "d35cf0069c50e5234db964ba441221409cfa79f9"
PINNED_SERVICE_API_VERSION = "2025-07-15"
PINNED_RUST_SDK_VERSION = "1.56.0"
RECOMMENDED_BOTO3_VERSION = "1.42.79"
DATASET_GENERATOR_VERSION = "rustfs-s3vectors-splitmix64-v1"
DEFAULT_COMPAT_SEED = 0x3557_0009_2025_0715
NON_FILTERABLE_BLOB_KEY = "blob"

ONE_MIB_BYTES = 1024 * 1024
SIXTY_MB_DECIMAL_BYTES = 60_000_000
SIXTY_MIB_BINARY_BYTES = 60 * 1024 * 1024

ACTIVE_OPERATIONS: tuple[str, ...] = (
    "CreateIndex",
    "CreateVectorBucket",
    "DeleteIndex",
    "DeleteVectorBucket",
    "DeleteVectorBucketPolicy",
    "DeleteVectors",
    "GetIndex",
    "GetVectorBucket",
    "GetVectorBucketPolicy",
    "GetVectors",
    "ListIndexes",
    "ListTagsForResource",
    "ListVectorBuckets",
    "ListVectors",
    "PutVectorBucketDefaultIndexMode",
    "PutVectorBucketPolicy",
    "PutVectors",
    "QueryVectors",
    "TagResource",
    "UntagResource",
    "UpdateIndexMode",
    "UpdateMetadataConfiguration",
)

DEFERRED_OPERATIONS: tuple[str, ...] = (
    "PutVectorBucketLogging",
    "GetVectorBucketLogging",
)

EMPTY_OUTPUT_OPERATIONS: frozenset[str] = frozenset(
    {
        "DeleteIndex",
        "DeleteVectorBucket",
        "DeleteVectorBucketPolicy",
        "DeleteVectors",
        "PutVectorBucketDefaultIndexMode",
        "PutVectorBucketPolicy",
        "PutVectors",
        "TagResource",
        "UntagResource",
        "UpdateIndexMode",
    }
)

MASK64 = (1 << 64) - 1
ASCII_ALPHABET = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"


class SplitMix64:
    """Bit-exact counterpart of `SplitMix64` in `compat_harness/datasets.rs`."""

    def __init__(self, seed: int) -> None:
        self.state = seed & MASK64

    def next_u64(self) -> int:
        self.state = (self.state + 0x9E37_79B9_7F4A_7C15) & MASK64
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58_476D_1CE4_E5B9) & MASK64
        z = ((z ^ (z >> 27)) * 0x94D0_49BB_1331_11EB) & MASK64
        return (z ^ (z >> 31)) & MASK64

    def next_dyadic_f32(self) -> float:
        raw = ((self.next_u64() >> 58) & 0x3F) - 32
        return float(raw) / 32.0


def record_stream_seed(base_seed: int, record_index: int) -> int:
    return (base_seed ^ ((record_index * 0xD6E8_FEB8_6659_FD93) & MASK64)) & MASK64


def deterministic_vector(base_seed: int, record_index: int, dimension: int) -> list[float]:
    if not 1 <= dimension <= 4096:
        raise ValueError(f"dimension {dimension} outside 1..=4096")
    rng = SplitMix64(record_stream_seed(base_seed, record_index))
    values = [rng.next_dyadic_f32() for _ in range(dimension)]
    if all(v == 0.0 for v in values):
        values[0] = 0.5
    return values


def deterministic_ascii_payload(base_seed: int, record_index: int, byte_len: int) -> str:
    rng = SplitMix64(record_stream_seed(base_seed ^ 0xA5A5_5A5A_F0F0_0F0F, record_index))
    out = bytearray()
    while len(out) < byte_len:
        word = rng.next_u64()
        for shift in range(0, 64, 6):
            if len(out) == byte_len:
                break
            out.append(ASCII_ALPHABET[(word >> shift) & 0x3F])
    return out.decode("ascii")


def compact_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode("utf-8")


def measure_list_output_bytes(
    key: str, data: list[float], metadata: dict[str, Any], return_data: bool, return_metadata: bool
) -> int:
    item: dict[str, Any] = {"key": key}
    if return_data:
        item["data"] = {"float32": data}
    if return_metadata:
        item["metadata"] = metadata
    return len(compact_json_bytes(item))


def generate_large_metadata_record(
    base_seed: int,
    record_index: int,
    dimension: int,
    non_filterable_key: str,
    non_filterable_blob_len: int,
) -> dict[str, Any]:
    key = f"vec-{record_index:04d}"
    data = deterministic_vector(base_seed, record_index, dimension)
    tier = ("alpha", "beta", "gamma")[record_index % 3]
    blob = deterministic_ascii_payload(base_seed, record_index, non_filterable_blob_len)
    # Match serde_json::Map (BTreeMap lexical key order) so byte lengths match Rust exactly.
    filterable_only = dict(sorted({"seq": record_index, "tier": tier}.items()))
    non_filterable_only = {non_filterable_key: blob}
    metadata = dict(sorted({**filterable_only, **non_filterable_only}.items()))

    total_meta_bytes = len(compact_json_bytes(metadata))
    if total_meta_bytes > 102_400:
        raise ValueError(f"metadata {total_meta_bytes} B exceeds 102,400 B ceiling")
    filterable_bytes = len(compact_json_bytes(filterable_only))
    non_filterable_bytes = len(compact_json_bytes(non_filterable_only))
    key_bytes = len(key.encode("utf-8"))
    raw_vec_bytes = dimension * 4

    return {
        "wire": {
            "key": key,
            "data": {"float32": data},
            "metadata": metadata,
        },
        "accounting": {
            "key": key,
            "key_utf8_bytes": key_bytes,
            "dimension": dimension,
            "raw_vector_f32_bytes": raw_vec_bytes,
            "filterable_metadata_json_bytes": filterable_bytes,
            "non_filterable_metadata_json_bytes": non_filterable_bytes,
            "total_metadata_json_bytes": total_meta_bytes,
            "raw_logical_record_bytes": key_bytes + raw_vec_bytes + total_meta_bytes,
            "list_json_bytes_key_only": measure_list_output_bytes(key, data, metadata, False, False),
            "list_json_bytes_data_only": measure_list_output_bytes(key, data, metadata, True, False),
            "list_json_bytes_metadata_only": measure_list_output_bytes(key, data, metadata, False, True),
            "list_json_bytes_data_and_metadata": measure_list_output_bytes(key, data, metadata, True, True),
        },
    }


def generate_exact_serialized_size_record(
    base_seed: int,
    record_index: int,
    dimension: int,
    non_filterable_key: str,
    target_list_json_bytes: int,
    return_data_for_target: bool = False,
) -> dict[str, Any]:
    empty = generate_large_metadata_record(base_seed, record_index, dimension, non_filterable_key, 0)
    field = "list_json_bytes_data_and_metadata" if return_data_for_target else "list_json_bytes_metadata_only"
    baseline = empty["accounting"][field]
    if target_list_json_bytes < baseline:
        raise ValueError(f"target {target_list_json_bytes} < baseline {baseline}")
    rec = generate_large_metadata_record(
        base_seed, record_index, dimension, non_filterable_key, target_list_json_bytes - baseline
    )
    assert rec["accounting"][field] == target_list_json_bytes
    return rec


def dataset_wire_sha256(records: list[dict[str, Any]]) -> str:
    payload = [r["wire"] for r in records]
    return hashlib.sha256(compact_json_bytes(payload)).hexdigest()


def encode_uri_component(value: str) -> str:
    return urllib.parse.quote(value, safe="-._~")


def camel_to_kebab(name: str) -> str:
    s1 = re.sub(r"(.)([A-Z][a-z]+)", r"\1-\2", name)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1-\2", s1).lower()


def camel_to_snake(name: str) -> str:
    return camel_to_kebab(name).replace("-", "_")


class S3VectorsResponse:
    def __init__(self, status: int, body: Any, raw_bytes: bytes, error_code: str | None = None) -> None:
        self.status = status
        self.body = body
        self.raw_bytes = raw_bytes
        self.error_code = error_code


class SigV4Driver:
    """Dependency-free SigV4 REST-JSON client for S3 Vectors (`2025-07-15`)."""

    def __init__(
        self,
        endpoint_url: str,
        region: str,
        access_key: str,
        secret_key: str,
        session_token: str | None = None,
    ) -> None:
        self.endpoint_url = endpoint_url.rstrip("/")
        parsed = urllib.parse.urlparse(self.endpoint_url)
        self.host = parsed.netloc
        self.region = region
        self.access_key = access_key
        self.secret_key = secret_key
        self.session_token = session_token
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def describe_driver(self) -> dict[str, Any]:
        return {"driver": "sigv4", "python": sys.version.split()[0], "native_operations": list(ACTIVE_OPERATIONS)}

    def _encode_operation(self, operation: str, params: dict[str, Any]) -> tuple[str, str, str, bytes]:
        if operation == "TagResource":
            arn = encode_uri_component(params["resourceArn"])
            return ("POST", f"/tags/{arn}", "", compact_json_bytes({"tags": params["tags"]}))
        if operation == "ListTagsForResource":
            arn = encode_uri_component(params["resourceArn"])
            return ("GET", f"/tags/{arn}", "", b"")
        if operation == "UntagResource":
            arn = encode_uri_component(params["resourceArn"])
            encoded_keys = sorted(encode_uri_component(k) for k in params["tagKeys"])
            query = "&".join(f"tagKeys={k}" for k in encoded_keys)
            return ("DELETE", f"/tags/{arn}", query, b"")
        return ("POST", f"/{operation}", "", compact_json_bytes(params))

    def _sign_headers(self, method: str, path: str, query: str, body: bytes) -> dict[str, str]:
        now = dt.datetime.now(dt.timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")
        payload_hash = hashlib.sha256(body).hexdigest()

        headers_to_sign: dict[str, str] = {
            "host": self.host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
        }
        if body or method == "POST":
            headers_to_sign["content-type"] = "application/json"
        if self.session_token:
            headers_to_sign["x-amz-security-token"] = self.session_token

        sorted_names = sorted(headers_to_sign.keys())
        canonical_headers = "".join(f"{k}:{headers_to_sign[k]}\n" for k in sorted_names)
        signed_headers = ";".join(sorted_names)
        # Non-S3 AWS services (including `s3vectors`) RFC-3986 normalize each URI path segment in SigV4,
        # which percent-encodes `%` in `/tags/{encodedArn}` to `%25`.
        canonical_uri = "/".join(encode_uri_component(seg) for seg in path.split("/"))
        canonical_request = "\n".join([method, canonical_uri, query, canonical_headers, signed_headers, payload_hash])

        credential_scope = f"{date_stamp}/{self.region}/s3vectors/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )

        def _hmac(key: bytes, msg: str) -> bytes:
            return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

        k_date = _hmac(f"AWS4{self.secret_key}".encode("utf-8"), date_stamp)
        k_region = _hmac(k_date, self.region)
        k_service = _hmac(k_region, "s3vectors")
        k_signing = _hmac(k_service, "aws4_request")
        signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

        out = dict(headers_to_sign)
        out["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{credential_scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )
        return out

    def call(self, operation: str, params: dict[str, Any]) -> S3VectorsResponse:
        method, path, query, body = self._encode_operation(operation, params)
        headers = self._sign_headers(method, path, query, body)
        url = f"{self.endpoint_url}{path}" + (f"?{query}" if query else "")
        req = urllib.request.Request(url, data=body if (body or method == "POST") else None, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=30) as resp:
                raw = resp.read()
                status = resp.status
                resp_headers = resp.headers
        except urllib.error.HTTPError as err:
            raw = err.read()
            status = err.code
            resp_headers = err.headers

        parsed_body: Any = {}
        if raw:
            try:
                parsed_body = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                parsed_body = {"_raw": raw.decode("utf-8", errors="replace")}

        error_code = None
        if status >= 400:
            header_err = resp_headers.get("x-amzn-errortype")
            if header_err:
                error_code = header_err.split(":", 1)[0]
            elif isinstance(parsed_body, dict):
                error_code = parsed_body.get("__type") or parsed_body.get("Code")
        return S3VectorsResponse(status=status, body=parsed_body, raw_bytes=raw, error_code=error_code)


def supports_input(shape: Any, value: Any) -> bool:
    """Inspect modeled members recursively, leaving free-form documents to botocore."""
    if shape is None:
        return not value
    if shape.type_name == "structure" and shape.is_document_type:
        return True
    if shape.type_name == "structure" and isinstance(value, dict):
        return all(key in shape.members and supports_input(shape.members[key], item) for key, item in value.items())
    if shape.type_name == "list" and isinstance(value, list):
        return all(supports_input(shape.member, item) for item in value)
    if shape.type_name == "map" and isinstance(value, dict):
        return all(supports_input(shape.value, item) for item in value.values())
    return True


class Boto3Driver:
    """Native boto3 `s3vectors` driver with explicit model inspection."""

    def __init__(self, sigv4_fallback: SigV4Driver, allow_fallback: bool) -> None:
        import boto3  # type: ignore[import-not-found]
        import botocore  # type: ignore[import-not-found]
        from botocore.config import Config  # type: ignore[import-not-found]

        self._boto3 = boto3
        self._botocore = botocore
        self._fallback = sigv4_fallback
        self._allow_fallback = allow_fallback
        self.client = boto3.client(
            "s3vectors",
            region_name=sigv4_fallback.region,
            endpoint_url=sigv4_fallback.endpoint_url,
            aws_access_key_id=sigv4_fallback.access_key,
            aws_secret_access_key=sigv4_fallback.secret_key,
            aws_session_token=sigv4_fallback.session_token,
            config=Config(proxies={}, connect_timeout=5, read_timeout=30, retries={"total_max_attempts": 1}),
        )
        self.native_ops = set(self.client.meta.service_model.operation_names)
        self.wire_operations: set[str] = set()

    def describe_driver(self) -> dict[str, Any]:
        return {
            "driver": "boto3",
            "boto3_version": self._boto3.__version__,
            "botocore_version": self._botocore.__version__,
            "native_operations": sorted(self.native_ops),
            "wire_supplemented_operations": sorted(self.wire_operations),
        }

    def call(self, operation: str, params: dict[str, Any]) -> S3VectorsResponse:
        from botocore.exceptions import ClientError  # type: ignore[import-not-found]

        op_model = self.client.meta.service_model.operation_model(operation) if operation in self.native_ops else None
        if op_model is None or not supports_input(op_model.input_shape, params):
            if self._allow_fallback:
                self.wire_operations.add(operation)
                return self._fallback.call(operation, params)
            raise RuntimeError(
                f"Installed botocore {self._botocore.__version__} cannot model this {operation} request. "
                "Upgrade the service model or pass --allow-wire-fallback."
            )
        method = getattr(self.client, camel_to_snake(operation))
        try:
            resp = method(**params)
            status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode", 200)
            clean = {k: v for k, v in resp.items() if k != "ResponseMetadata"}
            for k, v in list(clean.items()):
                if isinstance(v, dt.datetime):
                    clean[k] = v.timestamp()
                elif isinstance(v, dict):
                    for sk, sv in list(v.items()):
                        if isinstance(sv, dt.datetime):
                            v[sk] = sv.timestamp()
                elif isinstance(v, list):
                    for item in v:
                        if isinstance(item, dict):
                            for sk, sv in list(item.items()):
                                if isinstance(sv, dt.datetime):
                                    item[sk] = sv.timestamp()
            raw = b"" if operation in EMPTY_OUTPUT_OPERATIONS else compact_json_bytes(clean)
            return S3VectorsResponse(status=status, body=clean, raw_bytes=raw)
        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 400)
            code = exc.response.get("Error", {}).get("Code")
            return S3VectorsResponse(status=status, body=exc.response, raw_bytes=b"", error_code=code)


class AwsCliDriver:
    """AWS CLI v2 `aws s3vectors` subprocess driver."""

    def __init__(self, sigv4_fallback: SigV4Driver, allow_fallback: bool, aws_bin: str = "aws") -> None:
        self.aws_bin = aws_bin
        self._fallback = sigv4_fallback
        self._allow_fallback = allow_fallback
        self.version = subprocess.check_output([aws_bin, "--version"], text=True, stderr=subprocess.STDOUT).strip()
        help_raw = subprocess.check_output([aws_bin, "s3vectors", "help"], text=True, env={**os.environ, "AWS_PAGER": ""})
        help_clean = re.sub(r".\x08", "", help_raw)
        self.cli_subcommands = set(re.findall(r"^\s+[+o*]\s+(?:o\s+)?([a-z0-9-]+)\s*$", help_clean, re.MULTILINE))
        self._subcommand_help_cache: dict[str, str] = {}
        self.wire_operations: set[str] = set()

    def _subcommand_help(self, sub: str) -> str:
        cached = self._subcommand_help_cache.get(sub)
        if cached is None:
            raw = subprocess.check_output(
                [self.aws_bin, "s3vectors", sub, "help"],
                text=True,
                env={**os.environ, "AWS_PAGER": ""},
            )
            cached = re.sub(r".\x08", "", raw)
            self._subcommand_help_cache[sub] = cached
        return cached

    def _subcommand_supports_params(self, sub: str, params: dict[str, Any]) -> bool:
        if sub not in self.cli_subcommands:
            return False
        checked_fields: list[tuple[str, str]] = [
            ("queryTexts", "--query-texts"),
            ("returnScores", "--return-scores"),
            ("queryMode", "--query-mode"),
            ("defaultIndexMode", "--default-index-mode"),
            ("indexMode", "--index-mode"),
        ]
        needed_tokens: list[str] = [
            cli_flag for field_name, cli_flag in checked_fields if field_name in params
        ]
        if "textSearchConfigurations" in json.dumps(params):
            needed_tokens.append("textSearchConfigurations")
        if not needed_tokens:
            return True
        sub_help = self._subcommand_help(sub)
        return all(token in sub_help for token in needed_tokens)

    def describe_driver(self) -> dict[str, Any]:
        supported = sorted(op for op in ACTIVE_OPERATIONS if camel_to_kebab(op) in self.cli_subcommands)
        return {
            "driver": "aws-cli",
            "aws_cli_version": self.version,
            "native_operations": supported,
            "wire_supplemented_operations": sorted(self.wire_operations),
        }

    def call(self, operation: str, params: dict[str, Any]) -> S3VectorsResponse:
        sub = camel_to_kebab(operation)
        # Check cached `aws s3vectors <sub> help` so CLIs bundling botocore >= d35cf006 execute natively
        # and only older CLIs lacking newer d35cf006 fields fall back (when `--allow-wire-fallback` is set).
        if not self._subcommand_supports_params(sub, params):
            if self._allow_fallback:
                self.wire_operations.add(operation)
                return self._fallback.call(operation, params)
            raise RuntimeError(f"AWS CLI ({self.version}) does not natively model {operation} / d35cf006 fields")

        env = {
            **os.environ,
            "AWS_ACCESS_KEY_ID": self._fallback.access_key,
            "AWS_SECRET_ACCESS_KEY": self._fallback.secret_key,
            "AWS_DEFAULT_REGION": self._fallback.region,
            "AWS_REGION": self._fallback.region,
            "AWS_PAGER": "",
            "NO_PROXY": "*",
            "no_proxy": "*",
        }
        if self._fallback.session_token:
            env["AWS_SESSION_TOKEN"] = self._fallback.session_token

        # Avoid AWS CLI's automatic paginator swallowing `nextToken` / `maxResults` across all 4 paginators.
        cmd = [
            self.aws_bin,
            "s3vectors",
            sub,
            "--endpoint-url",
            self._fallback.endpoint_url,
            "--region",
            self._fallback.region,
            "--no-cli-pager",
            "--output",
            "json",
        ]
        if operation in ("ListVectorBuckets", "ListIndexes", "ListVectors", "QueryVectors"):
            cmd.append("--no-paginate")
        cmd.extend(["--cli-input-json", json.dumps(params)])

        proc = subprocess.run(cmd, env=env, text=True, capture_output=True, check=False)
        if proc.returncode == 0:
            raw = proc.stdout.encode("utf-8")
            body = json.loads(proc.stdout) if proc.stdout.strip() else {}
            return S3VectorsResponse(status=200, body=body, raw_bytes=raw)

        stderr = proc.stderr.strip()
        match = re.search(r"An error occurred \(([^)]+)\) when calling", stderr)
        if not match:
            raise RuntimeError(f"AWS CLI {operation} exited with {proc.returncode}: {stderr}")
        code = match.group(1)
        status_map = {
            "ValidationException": 400,
            "ServiceQuotaExceededException": 402,
            "AccessDeniedException": 403,
            "NotFoundException": 404,
            "ConflictException": 409,
            "ServiceUnavailableException": 503,
        }
        if code not in status_map:
            raise RuntimeError(f"Unexpected AWS CLI error for {operation}: {stderr}")
        return S3VectorsResponse(status=status_map[code], body={"stderr": stderr}, raw_bytes=b"", error_code=code)


@contextmanager
def spawned_rustfs_server(binary: str, region: str = "us-east-1"):
    binary = str(Path(shutil.which(binary) or binary).expanduser().resolve(strict=True))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    access_key = "rustfscompat"
    secret_key = secrets.token_hex(16)
    with tempfile.TemporaryDirectory(prefix="rustfs-pr09-compat-") as data_dir, tempfile.TemporaryFile(mode="w+b") as log:
        vol_root = Path(data_dir)
        volumes = [str(vol_root / f"vol{i}") for i in range(4)]
        for v in volumes:
            Path(v).mkdir(parents=True, exist_ok=True)
        env = {
            **os.environ,
            "RUSTFS_ADDRESS": address,
            "RUSTFS_ACCESS_KEY": access_key,
            "RUSTFS_SECRET_KEY": secret_key,
            "RUSTFS_REGION": region,
            "RUSTFS_S3VECTORS_ENABLE": "true",
            "RUSTFS_VOLUMES": " ".join(volumes),
        }
        proc = subprocess.Popen([binary, *volumes], cwd=data_dir, env=env, stdout=log, stderr=subprocess.STDOUT)
        endpoint = f"http://{address}"
        probe = SigV4Driver(endpoint, region, access_key, secret_key)
        try:
            deadline = time.monotonic() + 60
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    res = probe.call("ListVectorBuckets", {"maxResults": 1})
                    if res.status == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.25)
            else:
                raise RuntimeError(f"{binary} did not become ready (exit={proc.poll()})")
            yield {"endpoint": endpoint, "region": region, "access_key": access_key, "secret_key": secret_key}
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def canonicalize_arn(arn: str) -> str:
    return re.sub(r"^arn:aws[-a-z0-9]*:s3vectors:([a-z0-9-]+):([0-9]{12})?:bucket/(.+)$", r"arn:aws:s3vectors:\1:<ACCOUNT>:bucket/\3", arn)


def normalize_for_comparison(value: Any, prefix: str) -> Any:
    if isinstance(value, str):
        return canonicalize_arn(value).replace(prefix, "<RUN_PREFIX>")
    if isinstance(value, list):
        return [normalize_for_comparison(v, prefix) for v in value]
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in sorted(value.items()):
            nk = k.replace(prefix, "<RUN_PREFIX>")
            if k == "creationTime":
                out[nk] = "<TIMESTAMP>"
            elif k == "nextToken":
                out[nk] = "<NEXT_TOKEN>"
            elif k == "encryptionConfiguration" and v == {"sseType": "AES256"}:
                continue
            elif k in ("distance", "score", "fused", "vectorDistance") and type(v) in (int, float):
                out[nk] = round(float(v), 6)
            else:
                out[nk] = normalize_for_comparison(v, prefix)
        return out
    return value


class CreatedResources:
    """Track successful creates by requested name, including responses with missing ARNs."""

    def __init__(self, wire: SigV4Driver, is_rustfs: bool) -> None:
        self.wire = wire
        self.is_rustfs = is_rustfs
        self.buckets: list[str] = []
        self.indexes: list[tuple[str, str]] = []

    def __enter__(self) -> CreatedResources:
        return self

    def __exit__(self, exc_type: Any, error: BaseException | None, traceback: Any) -> None:
        requests = [
            ("DeleteIndex", {"vectorBucketName": bucket, "indexName": index})
            for bucket, index in reversed(self.indexes)
        ]
        requests.extend(("DeleteVectorBucket", {"vectorBucketName": bucket}) for bucket in reversed(self.buckets))
        failures = []
        for op, params in requests:
            try:
                response = self.wire.call(op, params)
                if response.status not in (200, 404):
                    failures.append(f"{op} {params} returned {response.status} ({response.error_code})")
            except Exception as exc:
                failures.append(f"{op} {params} failed with {exc}")
        if failures:
            message = "S3 Vectors cleanup failed: " + ", ".join(failures)
            if error is None:
                raise RuntimeError(message)
            if hasattr(error, "add_note"):
                error.add_note(message)
            else:
                print(message, file=sys.stderr)


def checked_next_token(body: dict[str, Any], seen: set[str], label: str) -> str | None:
    token = body.get("nextToken")
    if token is not None:
        if not isinstance(token, str) or not token or token in seen or len(seen) + 1 >= 2_000:
            raise AssertionError(f"{label}: invalid or non-terminating pagination")
        seen.add(token)
    return token


def run_22_op_suite(driver: Any, wire_driver: SigV4Driver, is_rustfs: bool, run_prefix: str) -> dict[str, Any]:
    """Executes all 22 active S3 Vectors operations and returns normalized outputs + pagination traversals."""
    with CreatedResources(wire_driver, is_rustfs) as owned:
        return _run_operations(driver, owned, run_prefix)


def _run_operations(driver: Any, owned: CreatedResources, run_prefix: str) -> dict[str, Any]:
    steps: dict[str, Any] = {}
    executed: set[str] = set()
    bkt_main = f"{run_prefix}-main"
    bkt_sib = f"{run_prefix}-sib"

    def expect_ok(op: str, params: dict[str, Any]) -> S3VectorsResponse:
        res = driver.call(op, params)
        if res.status != 200:
            raise AssertionError(f"{op} failed with {res.status} ({res.error_code}): {res.body}")
        executed.add(op)
        return res

    r_create = expect_ok("CreateVectorBucket", {"vectorBucketName": bkt_main, "tags": {"env": "compat", "role": "pr09"}})
    owned.buckets.append(bkt_main)
    bkt_arn = r_create.body["vectorBucketArn"]
    expect_ok("CreateVectorBucket", {"vectorBucketName": bkt_sib})
    owned.buckets.append(bkt_sib)

    dup = driver.call("CreateVectorBucket", {"vectorBucketName": bkt_main})
    assert dup.status == 409 and dup.error_code == "ConflictException", f"expected 409 ConflictException, got {dup.status}/{dup.error_code}"

    r_get_bkt = expect_ok("GetVectorBucket", {"vectorBucketName": bkt_main})
    steps["get_vector_bucket"] = normalize_for_comparison(r_get_bkt.body, run_prefix)

    # Independent token traversal on ListVectorBuckets
    listed_buckets: list[str] = []
    seen_tokens: set[str] = set()
    tok: str | None = None
    while True:
        req: dict[str, Any] = {"prefix": run_prefix, "maxResults": 1}
        if tok:
            req["nextToken"] = tok
        page = expect_ok("ListVectorBuckets", req)
        listed_buckets.extend(b["vectorBucketName"] for b in page.body["vectorBuckets"])
        tok = checked_next_token(page.body, seen_tokens, "ListVectorBuckets")
        if tok is None:
            break
    assert sorted(listed_buckets) == sorted([bkt_main, bkt_sib])

    expect_ok("PutVectorBucketDefaultIndexMode", {"vectorBucketName": bkt_main, "defaultIndexMode": "ENHANCED"})
    if owned.is_rustfs:
        classic = driver.call("PutVectorBucketDefaultIndexMode", {"vectorBucketName": bkt_main, "defaultIndexMode": "CLASSIC"})
        assert classic.status == 400 and classic.error_code == "ValidationException"

    no_pol = driver.call("GetVectorBucketPolicy", {"vectorBucketName": bkt_main})
    assert no_pol.status == 404 and no_pol.error_code == "NotFoundException"
    pol = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Deny",
                    "Principal": "*",
                    "Action": "s3vectors:GetVectors",
                    "Resource": f"{bkt_arn}/index/uncreated",
                }
            ],
        }
    )
    expect_ok("PutVectorBucketPolicy", {"vectorBucketName": bkt_main, "policy": pol})
    expect_ok("GetVectorBucketPolicy", {"vectorBucketArn": bkt_arn})
    expect_ok("DeleteVectorBucketPolicy", {"vectorBucketName": bkt_main})

    expect_ok("TagResource", {"resourceArn": bkt_arn, "tags": {"extra": "1"}})
    tags = expect_ok("ListTagsForResource", {"resourceArn": bkt_arn})
    assert tags.body["tags"]["extra"] == "1"
    expect_ok("UntagResource", {"resourceArn": bkt_arn, "tagKeys": ["extra", "role"]})

    r_idx = expect_ok(
        "CreateIndex",
        {
            "vectorBucketName": bkt_main,
            "indexName": "idx.search",
            "dataType": "float32",
            "dimension": 2,
            "distanceMetric": "euclidean",
            "metadataConfiguration": {
                "nonFilterableMetadataKeys": [NON_FILTERABLE_BLOB_KEY],
                "textSearchConfigurations": [{"metadataKey": "title"}],
            },
        },
    )
    owned.indexes.append((bkt_main, "idx.search"))
    idx_arn = r_idx.body["indexArn"]
    expect_ok("GetIndex", {"indexArn": idx_arn})
    r_li = expect_ok("ListIndexes", {"vectorBucketName": bkt_main, "prefix": "idx."})
    assert [i["indexName"] for i in r_li.body["indexes"]] == ["idx.search"]

    expect_ok("UpdateIndexMode", {"indexArn": idx_arn, "indexMode": "ENHANCED"})

    expect_ok(
        "PutVectors",
        {
            "indexArn": idx_arn,
            "vectors": [
                {"key": "v1", "data": {"float32": [0.0, 0.0]}, "metadata": {"title": "aurora", "group": "g1", "blob": "x"}},
                {"key": "v2", "data": {"float32": [2.0, 0.0]}, "metadata": {"title": "aurora aurora", "group": "g1", "blob": "y"}},
            ],
        },
    )
    got_vecs = expect_ok("GetVectors", {"indexArn": idx_arn, "keys": ["v1", "v2"], "returnData": True, "returnMetadata": True})
    assert len(got_vecs.body["vectors"]) == 2
    listed_vecs = expect_ok("ListVectors", {"indexArn": idx_arn})
    assert {v["key"] for v in listed_vecs.body["vectors"]} == {"v1", "v2"}

    q_res = expect_ok(
        "QueryVectors",
        {
            "indexArn": idx_arn,
            "topK": 2,
            "queryVector": {"float32": [0.0, 0.0]},
            "queryTexts": [{"metadataKey": "title", "text": "aurora"}],
            "returnDistance": True,
            "returnScores": True,
        },
    )
    steps["query_hybrid"] = normalize_for_comparison(q_res.body, run_prefix)

    # UpdateMetadataConfiguration delete (immediate, synchronous transition)
    expect_ok(
        "UpdateMetadataConfiguration",
        {"indexArn": idx_arn, "delete": {"textSearchConfigurations": [{"metadataKey": "title"}]}},
    )

    expect_ok("DeleteVectors", {"indexArn": idx_arn, "keys": ["v1"]})
    non_empty_bkt_del = driver.call("DeleteVectorBucket", {"vectorBucketName": bkt_main})
    assert non_empty_bkt_del.status == 409 and non_empty_bkt_del.error_code == "ConflictException"

    expect_ok("DeleteIndex", {"indexArn": idx_arn})
    owned.indexes.remove((bkt_main, "idx.search"))
    for bucket in (bkt_sib, bkt_main):
        selector = {"vectorBucketName": bucket}
        expect_ok("DeleteVectorBucket", selector)
        owned.buckets.remove(bucket)
        after = driver.call("GetVectorBucket", selector)
        if after.status != 404 or after.error_code != "NotFoundException":
            raise AssertionError(f"GetVectorBucket after delete returned {after.status} ({after.error_code})")

    if owned.is_rustfs:
        # The previous physical bucket can still be retiring when its name is reused.
        selector = {"vectorBucketName": bkt_main}
        recreated = expect_ok("CreateVectorBucket", selector)
        owned.buckets.append(bkt_main)
        if recreated.body["vectorBucketArn"] != bkt_arn:
            raise AssertionError("Recreated bucket changed the public ARN")
        if expect_ok("ListTagsForResource", {"resourceArn": bkt_arn}).body["tags"] != {}:
            raise AssertionError("Recreated bucket retained tags from the previous bucket")
        listing = expect_ok("ListIndexes", selector)
        if listing.body["indexes"] != [] or "nextToken" in listing.body:
            raise AssertionError("Recreated bucket must have an empty index listing")
        expect_ok("DeleteVectorBucket", selector)
        owned.buckets.remove(bkt_main)

    assert executed == set(ACTIVE_OPERATIONS), f"missing operations: {set(ACTIVE_OPERATIONS) - executed}"
    return {"executed_operations": sorted(executed), "normalized_steps": steps, "wire_endpoint": owned.wire.endpoint_url}


def _same_json(actual: Any, expected: Any) -> bool:
    """Accept equivalent JSON numbers while keeping booleans distinct from 0 and 1."""
    if isinstance(expected, dict):
        return (
            isinstance(actual, dict)
            and actual.keys() == expected.keys()
            and all(_same_json(actual[k], v) for k, v in expected.items())
        )
    if isinstance(expected, list):
        return (
            isinstance(actual, list)
            and len(actual) == len(expected)
            and all(_same_json(a, b) for a, b in zip(actual, expected))
        )
    if type(expected) in (int, float):
        return type(actual) in (int, float) and actual == expected
    return type(actual) is type(expected) and actual == expected


def _list_vectors_sample(
    wire: SigV4Driver,
    index_arn: str,
    by_key: dict[str, Any],
    dataset: str,
    projection: str,
    params: dict[str, Any],
    is_rustfs: bool,
) -> dict[str, Any]:
    label = f"{dataset}/{projection}"
    pages = []
    seen_keys: set[str] = set()
    for segment in range(params.get("segmentCount", 1)):
        req = {"indexArn": index_arn, **params}
        if "segmentCount" in params:
            req["segmentIndex"] = segment
        seen_tokens: set[str] = set()
        while True:
            res = wire.call("ListVectors", req)
            if res.status != 200:
                raise AssertionError(f"{label}: ListVectors failed with {res.status} ({res.error_code})")
            vecs = res.body["vectors"]
            token = checked_next_token(res.body, seen_tokens, label)
            if len(vecs) > params["maxResults"] or (is_rustfs and not vecs and ("nextToken" in req or token is not None)):
                raise AssertionError(f"{label}: invalid page size {len(vecs)}")
            raw_logical = 0
            projected = 0
            for vector in vecs:
                key = vector["key"]
                if key not in by_key or key in seen_keys:
                    raise AssertionError(f"{label}: unexpected or repeated key {key}")
                seen_keys.add(key)
                source = by_key[key]
                for field, flag in (("data", "returnData"), ("metadata", "returnMetadata")):
                    if params.get(flag, False):
                        if not _same_json(vector.get(field), source["wire"][field]):
                            raise AssertionError(f"{label}: incorrect {field} for {key}")
                    elif field in vector:
                        raise AssertionError(f"{label}: unexpected {field} for {key}")
                sizes = source["accounting"]
                raw_logical += sizes["raw_logical_record_bytes"]
                item_bytes = sizes["key_utf8_bytes"]
                if params.get("returnData"):
                    item_bytes += sizes["raw_vector_f32_bytes"]
                if params.get("returnMetadata"):
                    item_bytes += sizes["filterable_metadata_json_bytes"] + sizes["non_filterable_metadata_json_bytes"]
                if is_rustfs and projected == 0 and "nextToken" in req:
                    # The generated string payloads fit the decoded memory budget at the byte boundary.
                    previous = pages[-1]
                    if (
                        previous["item_count"] < params["maxResults"]
                        and previous["projected_raw_column_bytes"] + item_bytes <= SIXTY_MIB_BINARY_BYTES
                    ):
                        raise AssertionError(f"{label}: RustFS ended the page early, {key} still fit")
                projected += item_bytes
            if is_rustfs and projected > SIXTY_MIB_BINARY_BYTES:
                raise AssertionError(f"{label}: RustFS page exceeds 60 MiB ({projected} bytes)")
            pages.append(
                {
                    "page_index": len(pages),
                    "segment_index": req.get("segmentIndex"),
                    "item_count": len(vecs),
                    "first_key": vecs[0]["key"] if vecs else None,
                    "last_key": vecs[-1]["key"] if vecs else None,
                    "serialized_vectors_json_bytes": sum(len(compact_json_bytes(v)) for v in vecs),
                    "wire_response_body_bytes": len(res.raw_bytes),
                    "raw_logical_dataset_bytes": raw_logical,
                    "projected_raw_column_bytes": projected,
                    "has_next_token": token is not None,
                }
            )
            if token is None:
                break
            req = {**req, "nextToken": token}
    if seen_keys != by_key.keys():
        raise AssertionError(f"{label}: missing {len(by_key.keys() - seen_keys)} keys")
    return {
        "dataset": dataset,
        "dimension": next(iter(by_key.values()))["accounting"]["dimension"],
        "projection": projection,
        "request": params,
        "total_items": len(seen_keys),
        "pages": pages,
    }


def collect_list_vectors_samples(wire: SigV4Driver, profile: str, run_prefix: str, *, is_rustfs: bool = False) -> list[dict[str, Any]]:
    bucket = f"{run_prefix}-lv"
    samples: list[dict[str, Any]] = []
    with CreatedResources(wire, is_rustfs) as owned:
        created_bucket = wire.call("CreateVectorBucket", {"vectorBucketName": bucket})
        if created_bucket.status != 200:
            raise AssertionError(f"CreateVectorBucket failed with {created_bucket.status}: {created_bucket.body}")
        owned.buckets.append(bucket)
        configs = [("16x96k_1mib", 256, (16,))]
        if profile in ("60mb", "all"):
            configs.append(("642x96k_60mib", 512, (611, 612, 642)))

        for label, dim, checkpoints in configs:
            idx_name = f"lv.{label.replace('_', '-')}"
            created = wire.call(
                "CreateIndex",
                {
                    "vectorBucketName": bucket,
                    "indexName": idx_name,
                    "dataType": "float32",
                    "dimension": dim,
                    "distanceMetric": "cosine",
                    "metadataConfiguration": {"nonFilterableMetadataKeys": [NON_FILTERABLE_BLOB_KEY]},
                },
            )
            if created.status != 200:
                raise AssertionError(f"CreateIndex failed with {created.status}: {created.body}")
            owned.indexes.append((bucket, idx_name))
            idx_arn = created.body["indexArn"]
            by_key = {}
            # Reuse each deterministic prefix when growing the same index across both byte thresholds.
            for count in checkpoints:
                for start in range(len(by_key), count, 100):
                    chunk = []
                    for i in range(start, min(start + 100, count)):
                        record = generate_large_metadata_record(DEFAULT_COMPAT_SEED, i, dim, NON_FILTERABLE_BLOB_KEY, 96_000)
                        by_key[record["wire"]["key"]] = record
                        chunk.append(record["wire"])
                    put_res = wire.call("PutVectors", {"indexArn": idx_arn, "vectors": chunk})
                    if put_res.status != 200:
                        raise AssertionError(f"PutVectors failed with {put_res.status} ({put_res.error_code})")

                dataset = label if count == checkpoints[-1] else f"{count}x96k_60mb"
                projections = {"false-false": {"returnData": False, "returnMetadata": False}}
                if count == checkpoints[-1]:
                    projections = {
                        "defaults": {},
                        **projections,
                        "true-false": {"returnData": True, "returnMetadata": False},
                        "false-true": {"returnData": False, "returnMetadata": True},
                        "true-true": {"returnData": True, "returnMetadata": True},
                    }
                    if count == 642:
                        projections["true-true-16-segments"] = {**projections["true-true"], "segmentCount": 16}
                for projection, fields in projections.items():
                    params = {"maxResults": 1000, **fields}
                    samples.append(_list_vectors_sample(wire, idx_arn, by_key, dataset, projection, params, is_rustfs))

            deleted = wire.call("DeleteIndex", {"indexArn": idx_arn})
            if deleted.status != 200:
                raise AssertionError(f"DeleteIndex failed with {deleted.status}: {deleted.body}")
            owned.indexes.remove((bucket, idx_name))
    return samples


def _page_sizes(samples: list[dict[str, Any]]) -> dict[tuple[str, str], list[tuple[int | None, int]]]:
    return {
        (sample["dataset"], sample["projection"]): [(p["segment_index"], p["item_count"]) for p in sample["pages"]]
        for sample in samples
    }


def run_self_test() -> dict[str, Any]:
    v0 = deterministic_vector(DEFAULT_COMPAT_SEED, 0, 4)
    assert len(v0) == 4 and all(-1.0 <= x < 1.0 for x in v0)
    recs = [generate_large_metadata_record(DEFAULT_COMPAT_SEED, i, 8, NON_FILTERABLE_BLOB_KEY, 64) for i in range(4)]
    digest = dataset_wire_sha256(recs)

    # Verify exact single-byte 1 MiB boundary recipe matches Rust harness arithmetic.
    first_15 = [
        generate_exact_serialized_size_record(DEFAULT_COMPAT_SEED, i, 64, NON_FILTERABLE_BLOB_KEY, 65_536, False)
        for i in range(15)
    ]
    r_exact = generate_exact_serialized_size_record(DEFAULT_COMPAT_SEED, 15, 64, NON_FILTERABLE_BLOB_KEY, 65_536, False)
    total_exact = sum(r["accounting"]["list_json_bytes_metadata_only"] for r in [*first_15, r_exact])
    assert total_exact == ONE_MIB_BYTES

    # The ASCII payload needs no JSON escaping. Compute the variable overhead for each key.
    totals = [0]
    for index in range(642):
        empty = generate_large_metadata_record(DEFAULT_COMPAT_SEED, index, 512, NON_FILTERABLE_BLOB_KEY, 0)
        totals.append(totals[-1] + empty["accounting"]["raw_logical_record_bytes"] + 96_000)
    assert totals[611] < SIXTY_MB_DECIMAL_BYTES < totals[612]
    assert totals[641] < SIXTY_MIB_BINARY_BYTES < totals[642]

    # Verify CLI arg parser BooleanOptionalAction supports both `--allow-wire-fallback` and `--no-allow-wire-fallback`.
    p = build_arg_parser()
    assert p.parse_args([]).allow_wire_fallback is True
    assert p.parse_args(["--allow-wire-fallback"]).allow_wire_fallback is True
    assert p.parse_args(["--no-allow-wire-fallback"]).allow_wire_fallback is False

    return {
        "self_test": "passed",
        "generator_version": DATASET_GENERATOR_VERSION,
        "botocore_commit": PINNED_BOTOCORE_COMMIT,
        "api_version": PINNED_SERVICE_API_VERSION,
        "active_operations_count": len(ACTIVE_OPERATIONS),
        "deferred_operations": list(DEFERRED_OPERATIONS),
        "sample_4x8d_64b_sha256": digest,
        "vector_0_4d": v0,
        "exact_1mib_bytes": total_exact,
        "raw_logical_bytes_by_record_count": {str(count): totals[count] for count in (611, 612, 642)},
    }


def build_driver(name: str, wire: SigV4Driver, allow_fallback: bool) -> Any:
    if name == "sigv4":
        return wire
    if name == "boto3":
        return Boto3Driver(wire, allow_fallback)
    if name == "aws-cli":
        return AwsCliDriver(wire, allow_fallback)
    raise ValueError(f"Unknown driver {name}")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--self-test", action="store_true", help="Run offline deterministic generator & boundary self-tests")
    parser.add_argument("--target", choices=("rustfs", "aws", "dual"), default="rustfs")
    parser.add_argument("--driver", choices=("sigv4", "boto3", "aws-cli"), default="sigv4")
    parser.add_argument(
        "--allow-wire-fallback",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Allow SigV4 wire fallback when an older installed boto3/aws-cli lacks newer d35cf006 ops/fields",
    )
    parser.add_argument("--rustfs-endpoint", default=os.environ.get("RUSTFS_ENDPOINT"))
    parser.add_argument("--rustfs-binary", help="Optional path to rustfs binary to spawn locally")
    parser.add_argument("--rustfs-region", default=os.environ.get("RUSTFS_REGION", "us-east-1"))
    parser.add_argument("--rustfs-access-key", default=os.environ.get("RUSTFS_ACCESS_KEY", "rustfsadmin"))
    parser.add_argument("--rustfs-secret-key", default=os.environ.get("RUSTFS_SECRET_KEY", "rustfsadmin"))
    parser.add_argument("--aws-region", default=os.environ.get("AWS_REGION", "us-east-1"))
    parser.add_argument("--aws-endpoint", default=os.environ.get("RUSTFS_S3VECTORS_COMPAT_AWS_ENDPOINT_URL"))
    parser.add_argument(
        "--list-vectors-profile",
        choices=("none", "1mib", "60mb", "all"),
        default="1mib",
        help="Use 60mb or all to include 611, 612 and 642 records and all 16 segments",
    )
    parser.add_argument("--output-json", help="Optional file path to write JSON compatibility report")
    return parser


def main() -> int:
    parser = build_arg_parser()
    args = parser.parse_args()

    if args.self_test:
        report = run_self_test()
        text = json.dumps(report, indent=2)
        print(text)
        if args.output_json:
            Path(args.output_json).write_text(text + "\n", encoding="utf-8")
        return 0

    results: dict[str, Any] = {
        "botocore_commit": PINNED_BOTOCORE_COMMIT,
        "generator_version": DATASET_GENERATOR_VERSION,
        "default_seed_hex": hex(DEFAULT_COMPAT_SEED),
        "service_api_version": PINNED_SERVICE_API_VERSION,
        "rust_sdk_version": PINNED_RUST_SDK_VERSION,
        "recommended_boto3_version": RECOMMENDED_BOTO3_VERSION,
        "targets": {},
    }

    def execute_against_rustfs(endpoint: str, region: str, ak: str, sk: str) -> None:
        wire = SigV4Driver(endpoint, region, ak, sk)
        drv = build_driver(args.driver, wire, args.allow_wire_fallback)
        prefix = f"pycompat-rfs-{secrets.token_hex(4)}"
        suite = run_22_op_suite(drv, wire, True, prefix)
        lv = (
            collect_list_vectors_samples(wire, args.list_vectors_profile, prefix, is_rustfs=True)
            if args.list_vectors_profile != "none"
            else []
        )
        results["targets"]["rustfs"] = {"driver": drv.describe_driver(), "suite": suite, "list_vectors_samples": lv}

    if args.target in ("rustfs", "dual"):
        if args.rustfs_binary:
            with spawned_rustfs_server(args.rustfs_binary, args.rustfs_region) as srv:
                execute_against_rustfs(srv["endpoint"], srv["region"], srv["access_key"], srv["secret_key"])
        elif args.rustfs_endpoint:
            execute_against_rustfs(
                args.rustfs_endpoint, args.rustfs_region, args.rustfs_access_key, args.rustfs_secret_key
            )
        else:
            raise SystemExit("--target rustfs/dual requires --rustfs-endpoint or --rustfs-binary")

    if args.target in ("aws", "dual"):
        aws_ep = args.aws_endpoint or f"https://s3vectors.{args.aws_region}.api.aws"
        aws_ak = os.environ["AWS_ACCESS_KEY_ID"]
        aws_sk = os.environ["AWS_SECRET_ACCESS_KEY"]
        aws_tok = os.environ.get("AWS_SESSION_TOKEN")
        wire = SigV4Driver(aws_ep, args.aws_region, aws_ak, aws_sk, aws_tok)
        drv = build_driver(args.driver, wire, args.allow_wire_fallback)
        prefix = f"pycompat-aws-{secrets.token_hex(4)}"
        suite = run_22_op_suite(drv, wire, False, prefix)
        lv = (
            collect_list_vectors_samples(wire, args.list_vectors_profile, prefix)
            if args.list_vectors_profile != "none"
            else []
        )
        results["targets"]["aws"] = {"driver": drv.describe_driver(), "suite": suite, "list_vectors_samples": lv}

    if args.target == "dual":
        rfs_steps = results["targets"]["rustfs"]["suite"]["normalized_steps"]
        aws_steps = results["targets"]["aws"]["suite"]["normalized_steps"]
        results["dual_comparison"] = {
            "matching_steps": _same_json(rfs_steps, aws_steps),
            "rustfs_steps": rfs_steps,
            "aws_steps": aws_steps,
        }
        if args.list_vectors_profile != "none":
            rustfs_samples = results["targets"]["rustfs"]["list_vectors_samples"]
            aws_samples = results["targets"]["aws"]["list_vectors_samples"]
            results["dual_comparison"]["list_vectors_page_sizes_match"] = _page_sizes(rustfs_samples) == _page_sizes(aws_samples)

    rendered = json.dumps(results, indent=2)
    print(rendered)
    if args.output_json:
        Path(args.output_json).write_text(rendered + "\n", encoding="utf-8")
    if args.target == "dual" and not results["dual_comparison"]["matching_steps"]:
        raise AssertionError("Dual-target normalized mismatch. See dual_comparison in the JSON report.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
