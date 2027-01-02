#!/usr/bin/env python3
"""Verify Trino writes against a dedicated RustFS object-backed Iceberg warehouse."""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from threading import Barrier
from urllib.parse import urlsplit

import engine_compatibility as engines
import pyiceberg_smoke as rest

TRINO_SOURCE = "rustfs-trino-smoke"
RECOVERY_TIMEOUT = 5


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-server", default="http://127.0.0.1:8080")
    parser.add_argument("--trino-user", default="rustfs-smoke")
    parser.add_argument("--trino-version", default=engines.DEFAULT_TRINO_VERSION)
    parser.add_argument("--catalog-name", required=True, help="Trino write catalog using the warehouse-scoped writer.")
    parser.add_argument("--read-only-catalog", required=True, help="Trino read_only catalog using the same writer.")
    parser.add_argument("--denied-catalog", required=True, help="Trino write catalog using a read-only RustFS identity.")
    parser.add_argument("--endpoint", default=os.getenv("RUSTFS_ENDPOINT", "http://127.0.0.1:9000"))
    parser.add_argument("--warehouse", required=True, help="Existing disposable table bucket. Unregistering leaves files in storage.")
    parser.add_argument("--catalog-dir", type=Path, help="Directory containing the deployed static Trino catalog files; required for evidence.")
    parser.add_argument("--region", default=os.getenv("RUSTFS_REGION", "us-east-1"))
    parser.add_argument("--rest-path", choices=engines.TRINO_REST_SIGNING_NAMES, required=True)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--live-evidence-output", type=Path, help="New file for the result, SQL queries and table metadata.")
    parser.add_argument("--git-sha", default=os.getenv("RUSTFS_GIT_SHA"))
    parser.add_argument("--rustfs-build", default=os.getenv("RUSTFS_BUILD"))
    args = parser.parse_args(argv)
    if len({args.catalog_name.lower(), args.read_only_catalog.lower(), args.denied_catalog.lower()}) != 3:
        parser.error("provide three distinct Trino catalog names")
    for url in (args.endpoint, args.trino_server):
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None or parsed.query or parsed.fragment:
            parser.error("endpoints must be HTTP(S) URLs without credentials, query or fragment")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("timeout must be finite and positive")
    if args.live_evidence_output and not args.catalog_dir:
        parser.error("provide --catalog-dir for the deployed Trino catalogs when recording evidence")
    if args.live_evidence_output and not (args.git_sha and args.rustfs_build):
        parser.error("record the tested RustFS build and Git SHA when requesting evidence")
    args.access_key = os.getenv("RUSTFS_ACCESS_KEY")
    args.secret_key = os.getenv("RUSTFS_SECRET_KEY")
    if not args.access_key or not args.secret_key:
        parser.error("set RUSTFS_ACCESS_KEY and RUSTFS_SECRET_KEY for the warehouse-scoped writer")
    args.profile = "rustfs-compat" if args.rest_path == "/_iceberg" else "rustfs"
    args.rest_signing_name = engines.TRINO_REST_SIGNING_NAMES[args.rest_path]
    args.catalog_uri = args.endpoint.rstrip("/") + args.rest_path
    args.catalog_backing = "object"
    args.insecure = False
    args.bucket = args.warehouse
    args.namespace = "trino_smoke_" + uuid.uuid4().hex
    args.table = "events"
    return args


def expect(actual, expected, label):
    if actual != expected:
        raise ValueError(f"{label}: expected {expected!r}, received {actual!r}")


def deployed_catalogs(args):
    routes = {}
    for name, profile in ((args.catalog_name, "write"), (args.read_only_catalog, "read-only"), (args.denied_catalog, "write")):
        if not name or Path(name).name != name or "\\" in name:
            raise ValueError("Trino catalog names must be file names")
        expected = {
            "connector.name": "iceberg",
            "iceberg.catalog.type": "rest",
            "iceberg.rest-catalog.uri": args.catalog_uri,
            "iceberg.rest-catalog.warehouse": args.warehouse,
            "iceberg.rest-catalog.security": "SIGV4",
            "iceberg.rest-catalog.signing-name": args.rest_signing_name,
            "iceberg.security": engines.TRINO_PROFILES[profile],
            "s3.region": args.region,
            "s3.endpoint": args.endpoint.rstrip("/"),
        }
        settings = {}
        # The generator emits key=value; collect only public routing and authorization-mode settings.
        with (args.catalog_dir / f"{name}.properties").open(encoding="utf-8") as properties:
            for line in properties:
                key, separator, value = line.strip().partition("=")
                if separator and key in expected:
                    if key in settings:
                        raise ValueError(f"{name}: duplicate catalog setting {key}")
                    settings[key] = value.strip()
        for key, value in expected.items():
            if settings.get(key) != value:
                raise ValueError(f"{name}: deployed {key} does not match the requested {profile} profile")
        routes[name] = settings
    return routes


def trino_causes(error):
    cause = error.failure_info
    while cause:
        yield cause
        cause = cause.get("cause")


def is_commit_conflict(error):
    for cause in trino_causes(error):
        if cause.get("type", "").endswith(".CommitFailedException"):
            message = cause.get("message", "").lower()
            if any(indicator in message for indicator in ("conflict", "requirement failed", "concurrent", "stale", "409")):
                return True
    return False


def read_committed_rows(args, location):
    from pyiceberg.table import StaticTable

    properties = rest.catalog_properties(args)
    properties["s3.connect-timeout"] = properties["s3.request-timeout"] = str(args.timeout)
    table = StaticTable.from_metadata(location, properties=properties)
    rows = table.scan().to_arrow().select(["id", "label", "note"]).to_pylist()
    return sorted([[row["id"], row["label"], row["note"]] for row in rows])


def table_state(response, bucket):
    metadata = response["metadata"]
    location = response["metadata-location"]
    if not location.startswith(f"s3://{bucket}/"):
        raise ValueError(f"unexpected metadata location: {location}")
    schema = next(schema for schema in metadata["schemas"] if schema["schema-id"] == metadata["current-schema-id"])
    return {
        "uuid": str(uuid.UUID(metadata["table-uuid"])),
        "location": location,
        "schema_id": schema["schema-id"],
        "fields": [(field["id"], field["name"], field["type"]) for field in schema["fields"]],
        "snapshot": metadata.get("current-snapshot-id"),
        "snapshots": [snapshot["snapshot-id"] for snapshot in metadata.get("snapshots", [])],
    }


def verify_insert(before, after):
    expect(after["uuid"], before["uuid"], "INSERT table UUID")
    expect(after["fields"], before["fields"], "INSERT schema")
    if after["location"] == before["location"] or after["snapshot"] is None or after["snapshot"] in before["snapshots"]:
        raise ValueError("INSERT must publish new metadata and a new snapshot")
    expect(after["snapshots"], before["snapshots"] + [after["snapshot"]], "INSERT history")


def verify_add_column(before, after):
    expect(after["uuid"], before["uuid"], "ADD COLUMN table UUID")
    expect(after["snapshot"], before["snapshot"], "ADD COLUMN current snapshot")
    expect(after["snapshots"], before["snapshots"], "ADD COLUMN snapshot history")
    expect(after["fields"][:-1], before["fields"], "existing fields")
    expect(after["fields"][-1][1:], ("note", "string"), "added field")
    if before["schema_id"] == after["schema_id"] or before["location"] == after["location"]:
        raise ValueError("ADD COLUMN must publish a new schema and metadata file")


class Smoke:
    def __init__(self, args, deps):
        self.args = args
        self.deps = deps
        self.schema = ".".join(map(engines.quote_double_identifier, [args.catalog_name, args.namespace]))
        self.create_sql = f"CREATE SCHEMA {self.schema}"
        self.create_query_id = None
        self.schema_cleanup = None
        self.table = f'{self.schema}."events"'
        self.path = rest.table_endpoint_path(args)
        self.ns_path = rest.namespace_endpoint_path(args, args.namespace)
        self.checks = {}
        self.queries = []
        self.metadata = {}

    def sql(self, statement, *, recovery=False):
        from trino.dbapi import connect
        from trino.exceptions import TrinoQueryError

        args = self.args
        options = {"request_timeout": args.timeout}
        if recovery:
            options.update(max_attempts=1, request_timeout=min(args.timeout, RECOVERY_TIMEOUT),
                           session_properties={"query_max_run_time": f"{RECOVERY_TIMEOUT}s"})
        cursor = None
        try:
            with closing(connect(host=args.trino_server, user=args.trino_user,
                                 source=TRINO_SOURCE, encoding=None, **options)) as connection:
                cursor = connection.cursor()
                cursor.execute(statement)
                rows = cursor.fetchall()
                self.queries.append({"sql": statement, "query_id": cursor.query_id, "rows": rows})
                return rows
        except TrinoQueryError as error:
            self.queries.append({"sql": statement, "query_id": error.query_id, "error": error.error_name})
            raise
        except Exception:
            # execute() may have received the ID before fetching the final DDL result.
            if statement == self.create_sql and cursor is not None:
                self.create_query_id = cursor.query_id
            raise

    def state(self, stage):
        result = table_state(rest.signed_rest_request(self.args, self.deps, "GET", self.path), self.args.bucket)
        self.metadata[stage] = result
        return result

    def read(self, table):
        return self.sql(f"SELECT id, label, note FROM {table} ORDER BY id")

    def denied(self, catalog, role, expected_rows):
        from trino.exceptions import TrinoQueryError

        table = ".".join(map(engines.quote_double_identifier, [catalog, self.args.namespace, self.args.table]))
        expect(self.read(table), expected_rows, f"{role} SELECT")
        try:
            self.sql(f"INSERT INTO {table} VALUES (99, 'denied', NULL)")
        except TrinoQueryError as error:
            if role == "read-only" and error.error_name == "PERMISSION_DENIED":
                return
            if role == "write-denied" and any(
                "status code: 403" in cause.get("message", "").lower() and "access denied" in cause["message"].lower()
                for cause in trino_causes(error)
            ):
                return
            raise
        raise ValueError(f"{role} catalog accepted an INSERT")

    def concurrent_appends(self, initial_rows):
        from trino.exceptions import TrinoQueryError

        start = Barrier(2)

        def insert(row_id):
            start.wait(timeout=self.args.timeout)
            return self.sql(f"INSERT INTO {self.table} VALUES ({row_id}, 'parallel', NULL)")

        pending = []
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = {row_id: pool.submit(insert, row_id) for row_id in (4, 5)}
            for row_id, future in futures.items():
                try:
                    expect(future.result(), [[1]], "concurrent insert")
                except TrinoQueryError as error:
                    if not is_commit_conflict(error):
                        raise
                    pending.append(row_id)
        if len(pending) == 2:
            raise ValueError("both concurrent writers failed to commit")
        if pending:
            committed_rows = [[row_id, "parallel", None] for row_id in (4, 5) if row_id not in pending]
            expect(self.read(self.table), initial_rows + committed_rows, "rows before concurrent retry")
        for row_id in pending:
            expect(self.sql(f"INSERT INTO {self.table} VALUES ({row_id}, 'parallel', NULL)"), [[1]], "retry concurrent conflict")

    def exercise(self):
        args = self.args
        self.sql(f"CREATE TABLE {self.table} (id BIGINT, label VARCHAR) WITH (format = 'PARQUET', format_version = 2)")
        created = self.state("create")
        expect([f[1:] for f in created["fields"]], [("id", "long"), ("label", "string")], "initial schema")
        self.checks["create-table"] = "pass"
        expect(self.sql(f"INSERT INTO {self.table} VALUES (1, 'one'), (2, 'two')"), [[2]], "initial INSERT")
        first = self.state("insert")
        verify_insert(created, first)
        expect(self.sql(f"SELECT id, label FROM {self.table} ORDER BY id"), [[1, "one"], [2, "two"]], "reload")
        self.checks["insert"] = self.checks["select-reload"] = "pass"

        self.sql(f"ALTER TABLE {self.table} ADD COLUMN note VARCHAR")
        altered = self.state("add-column")
        verify_add_column(first, altered)
        expected = [[1, "one", None], [2, "two", None]]
        expect(self.read(self.table), expected, "existing rows after ADD COLUMN")
        expect(self.sql(f"INSERT INTO {self.table} VALUES (3, 'three', 'after')"), [[1]], "insert new field")
        expected.append([3, "three", "after"])
        appended = self.state("append")
        verify_insert(altered, appended)
        self.checks["add-column"] = "pass"

        stale = {"identifier": {"namespace": [args.namespace], "name": args.table},
                 "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": first["snapshot"]}],
                 "updates": [{"action": "set-properties", "updates": {"smoke.stale": "unexpected"}}]}
        error = rest.signed_rest_request_expect_error(args, self.deps, "POST", self.path, stale, {409})
        expect(json.loads(error.response_body)["error"]["type"], "CommitFailedException", "stale commit")
        expect(self.state("after-stale"), appended, "table after stale commit")
        self.checks["stale-commit"] = "pass"
        for catalog, role in [(args.read_only_catalog, "read-only"), (args.denied_catalog, "write-denied")]:
            self.denied(catalog, role, expected)
            expect(self.read(self.table), expected, "rows after denial")
            self.checks[role] = "pass"
        self.concurrent_appends(expected)
        expected += [[4, "parallel", None], [5, "parallel", None]]
        expect(self.read(self.table), expected, "committed concurrent rows")
        self.checks["concurrent-appends"] = "pass"

        final = self.state("cross-read")
        expect(final["uuid"], created["uuid"], "final table UUID")
        rows = read_committed_rows(args, final["location"])
        expect(rows, expected, "PyIceberg cross-read")
        self.checks["pyiceberg-cross-read"] = "pass"
        return final["location"], len(rows)

    def cleanup(self):
        try:
            rest.signed_rest_request(self.args, self.deps, "GET", self.path)
        except rest.RestRequestError as error:
            if error.status_code != 404:
                raise
        else:
            catalog = engines.quote_double_identifier(self.args.catalog_name)
            self.sql(f"CALL {catalog}.system.unregister_table('{self.args.namespace}', 'events')")
        rest.signed_rest_request_expect_error(self.args, self.deps, "GET", self.path, expected_statuses={404})
        self.sql(f"DROP SCHEMA {self.schema}")
        rest.signed_rest_request_expect_error(self.args, self.deps, "GET", self.ns_path, expected_statuses={404})

    def create_confirmed(self):
        lookup = (
            "SELECT state FROM system.runtime.queries "
            f"WHERE query_id = {engines.sql_string(self.create_query_id)} "
            f'AND "user" = current_user AND source = {engines.sql_string(TRINO_SOURCE)} '
            f'AND "query" = {engines.sql_string(self.create_sql)}'
        )
        for attempt in range(3):
            if attempt:
                time.sleep(0.1)
            rows = self.sql(lookup, recovery=True)
            if rows == [["FINISHED"]]:
                return True
            if len(rows) != 1 or rows == [["FAILED"]]:
                break
        return False

    def recover_schema(self, create_error):
        result = {"query_id": self.create_query_id, "status": "unconfirmed"}
        self.schema_cleanup = result
        try:
            if not self.create_query_id or not self.create_confirmed():
                return
            from trino.exceptions import Http502Error, Http503Error, Http504Error, TrinoConnectionError

            # No table was created by this run. Never unregister one during recovery.
            args = argparse.Namespace(**vars(self.args))
            args.timeout = min(args.timeout, RECOVERY_TIMEOUT)
            namespace = rest.signed_rest_request(args, self.deps, "GET", self.ns_path)
            expect(namespace["namespace"], [args.namespace], "created namespace")
            try:
                self.sql(f"DROP SCHEMA {self.schema} RESTRICT", recovery=True)
            except (TrinoConnectionError, Http502Error, Http503Error, Http504Error,
                    TimeoutError, ConnectionError, json.JSONDecodeError) as error:
                # DROP may have committed. Verify absence without issuing another mutation.
                result["drop_error"] = failure_message(error, self.args, stop=create_error)
            rest.signed_rest_request_expect_error(args, self.deps, "GET", self.ns_path, expected_statuses={404})
            result["status"] = "removed"
        except Exception as error:
            result.update(status="failed", error=failure_message(error, self.args, stop=create_error))

    def run(self):
        args = self.args
        expect(self.sql("SELECT version()"), [[args.trino_version]], "Trino server version")
        rest.discover_catalog_backing(args, self.deps)
        rest.signed_rest_request_expect_error(args, self.deps, "GET", self.ns_path, expected_statuses={404})
        try:
            self.sql(self.create_sql)
        except Exception as error:
            self.recover_schema(error)
            raise
        try:
            rest.signed_rest_request(args, self.deps, "GET", self.ns_path)
            return self.exercise()
        finally:
            self.cleanup()


def write_record(args, smoke, location, count):
    record = engines.live_conformance_evidence_record(
        client_name="Trino Iceberg REST catalog", client_version=args.trino_version, scenario=engines.TRINO_WRITE_SCENARIO,
        rustfs_build=args.rustfs_build, git_sha=args.git_sha, catalog_backing="object", endpoint=args.endpoint,
        warehouse=args.warehouse, rest_path=args.rest_path, namespace=args.namespace, table=args.table,
        metadata_location=location, run_timestamp_utc=datetime.now(timezone.utc).isoformat(),
        operator=args.trino_user, expected_status="pass", observed_status="pass", row_count=count,
        cleanup_result="unregistered-table-and-namespace", claim=engines.TRINO_WRITE_CLAIM,
        command=rest.redacted_command(sys.argv),
    )
    record.update(trino_profile="write", rest_signing_name=args.rest_signing_name, operations=smoke.checks)
    return record


def failure_message(error, args, *, stop=None):
    messages = []
    while error and error is not stop:
        messages.append(str(error))
        error = error.__cause__ or (None if error.__suppress_context__ else error.__context__)
    return ": ".join(messages).replace(args.access_key, "<redacted>").replace(args.secret_key, "<redacted>")


def main():
    args = parse_args()
    for endpoint in (args.endpoint, args.trino_server):
        rest.ensure_local_proxy_bypass(endpoint)
    document = {"namespace": args.namespace, "rest_path": args.rest_path}
    smoke = None
    try:
        with args.live_evidence_output.open("x", encoding="utf-8") if args.live_evidence_output else nullcontext() as output:
            try:
                if args.catalog_dir:
                    document["catalogs"] = deployed_catalogs(args)
                smoke = Smoke(args, rest.load_runtime_deps())
                document.update(checks=smoke.checks, queries=smoke.queries, metadata=smoke.metadata)
                location, count = smoke.run()
                if output:
                    record = write_record(args, smoke, location, count)
                    validation = engines.validate_live_conformance_evidence(record)
                    document.update(live_conformance_evidence=record, validation=validation, pyiceberg_version=version("pyiceberg"))
                document["status"] = "pass"
            except Exception as error:
                document.update(status="fail", error=failure_message(error, args))
                if smoke and smoke.schema_cleanup:
                    document["schema_cleanup"] = smoke.schema_cleanup
                    print(f"Schema cleanup: {json.dumps(smoke.schema_cleanup)}", file=sys.stderr)
                raise
            finally:
                if output:
                    json.dump(document, output, indent=2)
                    output.write("\n")
        print(json.dumps({"status": "pass", "namespace": args.namespace, "checks": smoke.checks}))
        return 0
    except Exception as error:
        print(f"Trino smoke failed for {args.namespace}: {failure_message(error, args)}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
