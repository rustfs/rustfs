#!/usr/bin/env python3
"""Unit tests for the RustFS table catalog engine compatibility helper."""

from __future__ import annotations

import json
import unittest

import engine_compatibility


class EngineCompatibilityTest(unittest.TestCase):
    def test_matrix_records_required_engine_scenarios_without_overclaiming(self) -> None:
        matrix = engine_compatibility.engine_compatibility_matrix()
        by_client = {entry["client"]: entry for entry in matrix}

        self.assertIn("PyIceberg", by_client)
        self.assertIn("Spark Iceberg REST catalog", by_client)
        self.assertIn("Trino Iceberg REST catalog", by_client)
        self.assertIn("DuckDB Iceberg", by_client)
        self.assertIn("StarRocks Iceberg REST catalog", by_client)

        pyiceberg = by_client["PyIceberg"]
        self.assertEqual(pyiceberg["status"], "automated-smoke")
        self.assertContainsScenario(pyiceberg, "create-namespace", "automated")
        self.assertContainsScenario(pyiceberg, "create-table", "automated")
        self.assertContainsScenario(pyiceberg, "append", "automated")
        self.assertContainsScenario(pyiceberg, "reload-table", "automated")
        self.assertContainsScenario(pyiceberg, "drop-table", "automated-with-cleanup")

        spark = by_client["Spark Iceberg REST catalog"]
        self.assertEqual(spark["status"], "manual-live-harness")
        self.assertContainsScenario(spark, "create-namespace", "manual-live-harness")
        self.assertContainsScenario(spark, "create-table", "manual-live-harness")
        self.assertContainsScenario(spark, "staged-create", "manual-live-harness")
        self.assertContainsScenario(spark, "reload-table", "manual-live-harness")
        self.assertContainsScenario(spark, "drop-table", "manual-live-harness")
        self.assertContainsScenario(spark, "commit-conflict", "manual-validation-required")

        trino = by_client["Trino Iceberg REST catalog"]
        self.assertEqual(trino["status"], "manual-live-read-probe")
        self.assertContainsScenario(trino, "catalog-load", "manual-live-probe")

        duckdb = by_client["DuckDB Iceberg"]
        self.assertEqual(duckdb["status"], "automated-smoke")
        self.assertEqual(duckdb["entrypoint"], "scripts/table-catalog/duckdb_smoke.py")
        self.assertContainsScenario(duckdb, "metadata-read", "automated")
        self.assertContainsScenario(duckdb, "catalog-attach", "automated")
        self.assertContainsScenario(duckdb, "write-table", "automated")
        self.assertContainsScenario(duckdb, "unsupported-boundaries", "automated")
        self.assertContainsScenario(duckdb, "multi-table-mode", "automated")

    def test_spark_config_uses_rustfs_rest_catalog_and_s3fileio(self) -> None:
        config = engine_compatibility.spark_catalog_config(
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="us-east-1",
            catalog_name="rustfs",
            rest_path="/iceberg",
            rest_signing_name="s3",
        )

        self.assertEqual(config["spark.sql.catalog.rustfs"], "org.apache.iceberg.spark.SparkCatalog")
        self.assertEqual(config["spark.sql.catalog.rustfs.type"], "rest")
        self.assertEqual(config["spark.sql.catalog.rustfs.uri"], "http://127.0.0.1:9000/iceberg")
        self.assertEqual(config["spark.sql.catalog.rustfs.warehouse"], "rustfs-s3table-smoke")
        self.assertEqual(config["spark.sql.catalog.rustfs.prefix"], "rustfs-s3table-smoke")
        self.assertEqual(config["spark.sql.catalog.rustfs.io-impl"], "org.apache.iceberg.aws.s3.S3FileIO")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.endpoint"], "http://127.0.0.1:9000")
        self.assertEqual(config["spark.sql.catalog.rustfs.rest.signing-name"], "s3")

    def test_spark_vendor_config_formats_aws_s3tables_profile(self) -> None:
        config = engine_compatibility.spark_vendor_catalog_config(
            profile="aws-s3tables",
            endpoint="https://s3tables.us-east-1.amazonaws.com",
            warehouse="ignored",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="us-east-1",
            catalog_name="rustfs",
            account_id="123456789012",
            table_bucket="analytics",
            catalog_uri=None,
            warehouse_name=None,
        )

        self.assertEqual(config["spark.sql.catalog.rustfs.uri"], "https://s3tables.us-east-1.amazonaws.com/iceberg")
        self.assertEqual(
            config["spark.sql.catalog.rustfs.warehouse"],
            "arn:aws:s3tables:us-east-1:123456789012:bucket/analytics",
        )
        self.assertEqual(config["spark.sql.catalog.rustfs.rest.signing-name"], "s3tables")
        self.assertNotIn("spark.sql.catalog.rustfs.s3.endpoint", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.path-style-access", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.access-key-id", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.secret-access-key", config)

    def test_spark_vendor_config_formats_cloudflare_catalog_profile(self) -> None:
        config = engine_compatibility.spark_vendor_catalog_config(
            profile="cloudflare-r2-data-catalog",
            endpoint="https://example.r2.cloudflarestorage.com",
            warehouse="ignored",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="auto",
            catalog_name="rustfs",
            account_id="000000000000",
            table_bucket="ignored",
            catalog_uri="https://catalog.example.com/iceberg",
            warehouse_name="analytics",
        )

        self.assertEqual(config["spark.sql.catalog.rustfs.uri"], "https://catalog.example.com/iceberg")
        self.assertEqual(config["spark.sql.catalog.rustfs.warehouse"], "analytics")
        self.assertEqual(config["spark.sql.catalog.rustfs.rest.signing-name"], "s3")
        self.assertNotIn("spark.sql.catalog.rustfs.s3.endpoint", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.path-style-access", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.access-key-id", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.secret-access-key", config)

    def test_spark_vendor_config_keeps_endpoint_for_s3_compatible_profiles(self) -> None:
        config = engine_compatibility.spark_vendor_catalog_config(
            profile="minio-aistor",
            endpoint="https://minio.example.com",
            warehouse="analytics",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="us-east-1",
            catalog_name="rustfs",
            account_id="000000000000",
            table_bucket="analytics",
            catalog_uri=None,
            warehouse_name=None,
        )

        self.assertEqual(config["spark.sql.catalog.rustfs.uri"], "https://minio.example.com/_iceberg")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.endpoint"], "https://minio.example.com")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.path-style-access"], "true")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.access-key-id"], "rustfsadmin")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.secret-access-key"], "rustfsadmin")
        self.assertEqual(config["spark.sql.catalog.rustfs.rest.signing-name"], "s3tables")

    def test_spark_sql_smoke_covers_staged_ctas_reload_and_cleanup(self) -> None:
        sql = engine_compatibility.spark_sql_smoke(
            catalog_name="rustfs",
            namespace="sales",
            table="orders",
            cleanup=True,
        )

        self.assertIn("CREATE NAMESPACE IF NOT EXISTS rustfs.`sales`", sql)
        self.assertIn("DROP TABLE IF EXISTS rustfs.`sales`.`orders`", sql)
        self.assertIn("CREATE TABLE rustfs.`sales`.`orders` USING iceberg AS", sql)
        self.assertIn("SELECT * FROM VALUES (1L, 'alpha'), (2L, 'beta')", sql)
        self.assertNotIn("INSERT INTO rustfs.`sales`.`orders`", sql)
        self.assertIn("REFRESH TABLE rustfs.`sales`.`orders`", sql)
        self.assertIn("SELECT COUNT(*) AS row_count FROM rustfs.`sales`.`orders`", sql)
        self.assertIn("DROP TABLE IF EXISTS rustfs.`sales`.`orders`", sql)
        self.assertIn("DROP NAMESPACE IF EXISTS rustfs.`sales`", sql)

    def test_spark_sql_rejects_unsafe_identifiers(self) -> None:
        with self.assertRaisesRegex(ValueError, "Spark identifier"):
            engine_compatibility.spark_sql_smoke(
                catalog_name="rustfs",
                namespace="sales`prod",
                table="orders",
            )

    def test_duckdb_rest_catalog_sql_uses_rustfs_compatibility_options(self) -> None:
        sql = engine_compatibility.duckdb_rest_catalog_sql(
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="us-east-1",
            catalog_name="rustfs",
            namespace="smoke",
            table="events",
            rest_path="/iceberg",
            rest_signing_name="s3",
        )

        self.assertIn("CREATE OR REPLACE SECRET rustfs_s3", sql)
        self.assertIn("ENDPOINT '127.0.0.1:9000'", sql)
        self.assertIn("SCOPE 's3://rustfs-s3table-smoke'", sql)
        self.assertIn("ATTACH 'rustfs-s3table-smoke' AS \"rustfs\"", sql)
        self.assertIn("ENDPOINT 'http://127.0.0.1:9000/iceberg'", sql)
        self.assertIn("SIGV4_SERVICE 's3'", sql)
        self.assertIn("STAGE_CREATE_TABLES false", sql)
        self.assertIn("SKIP_CREATE_TABLE_METADATA_UPDATES true", sql)
        self.assertIn("DISABLE_MULTI_TABLE_COMMIT true", sql)
        self.assertIn("REMOVE_FILES_ON_DELETE false", sql)
        self.assertIn("PURGE_REQUESTED false", sql)
        self.assertIn('FROM "rustfs"."smoke"."events"', sql)
        self.assertNotIn("ENDPOINT_TYPE", sql)

    def test_duckdb_rest_catalog_sql_supports_s3tables_alias(self) -> None:
        sql = engine_compatibility.duckdb_rest_catalog_sql(
            endpoint="https://rustfs.example",
            warehouse="analytics",
            access_key="access'key",
            secret_key="secret'key",
            region="us-east-1",
            catalog_name="rustfs_compat",
            namespace="smoke",
            table="events",
            rest_path="/_iceberg",
            rest_signing_name="s3tables",
        )

        self.assertIn("USE_SSL true", sql)
        self.assertIn("ENDPOINT 'rustfs.example'", sql)
        self.assertIn("ENDPOINT 'https://rustfs.example/_iceberg'", sql)
        self.assertIn("SIGV4_SERVICE 's3tables'", sql)
        self.assertIn("KEY_ID 'access''key'", sql)
        self.assertIn("SECRET 'secret''key'", sql)

    def test_duckdb_rest_catalog_sql_rejects_endpoint_without_scheme(self) -> None:
        with self.assertRaisesRegex(ValueError, "must include http:// or https://"):
            engine_compatibility.duckdb_rest_catalog_sql(
                endpoint="127.0.0.1:9000",
                warehouse="analytics",
                access_key="rustfsadmin",
                secret_key="rustfsadmin",
                region="us-east-1",
                catalog_name="rustfs",
                namespace="smoke",
                table="events",
                rest_path="/iceberg",
                rest_signing_name="s3",
            )

    def test_cli_prints_machine_readable_engine_matrix(self) -> None:
        payload = engine_compatibility.cli_json(["--print-engine-matrix"])
        document = json.loads(payload)

        self.assertIn("engine_compatibility", document)
        self.assertTrue(document["engine_compatibility"])

    def test_vendor_compatibility_audit_records_provider_gaps(self) -> None:
        audit = engine_compatibility.vendor_compatibility_audit()
        by_profile = {entry["profile"]: entry for entry in audit["providers"]}

        self.assertEqual(audit["claim_boundary"], "reference profiles and gap audit")
        self.assertEqual(audit["promotion_policy"], "live evidence required before compatibility claims expand")
        self.assertIn("aws-s3tables", by_profile)
        self.assertIn("minio-aistor", by_profile)
        self.assertIn("cloudflare-r2-data-catalog", by_profile)
        self.assertIn("oss-tables", by_profile)

        aws = by_profile["aws-s3tables"]
        self.assertEqual(aws["signing_name"], "s3tables")
        self.assertEqual(aws["warehouse_shape"], "arn:aws:s3tables:{region}:{account_id}:bucket/{table_bucket}")
        self.assertIn("iceberg-rest-routes", aws["audit_categories"])
        self.assertIn("error-shapes", aws["audit_categories"])
        self.assertIn("permission-actions", aws["audit_categories"])
        self.assertIn("maintenance-semantics", aws["audit_categories"])
        self.assertIn("credential-vending", aws["audit_categories"])
        self.assertEqual(aws["rustfs_claim"], "profile-generator-only")

        minio = by_profile["minio-aistor"]
        self.assertEqual(minio["catalog_base_path"], "/_iceberg")
        self.assertEqual(minio["signing_name"], "s3tables")
        self.assertEqual(minio["rustfs_claim"], "alias-smoke-plus-profile-generator")
        self.assertIn("private-extension-parity", minio["not_claimed"])

        cloudflare = by_profile["cloudflare-r2-data-catalog"]
        self.assertEqual(cloudflare["auth_model"], "api-token")
        self.assertIn("managed-maintenance-parity", cloudflare["not_claimed"])
        self.assertEqual(cloudflare["rustfs_claim"], "profile-generator-only")

        oss = by_profile["oss-tables"]
        self.assertEqual(oss["signing_name"], "osstables")
        self.assertEqual(oss["warehouse_shape"], "acs:osstables:{region}:{account_id}:bucket/{table_bucket}")
        self.assertIn("provider-error-code-parity", oss["not_claimed"])

        self.assertIn("full AWS S3 Tables compatibility", audit["global_not_claimed"])
        self.assertIn("full Cloudflare R2 Data Catalog interoperability", audit["global_not_claimed"])

    def test_vendor_compatibility_audit_has_stable_validation_steps(self) -> None:
        audit = engine_compatibility.vendor_compatibility_audit()
        step_names = {step["name"] for step in audit["required_validation_steps"]}

        self.assertIn("route-and-field-shape", step_names)
        self.assertIn("error-response-shape", step_names)
        self.assertIn("permission-action-mapping", step_names)
        self.assertIn("maintenance-behavior", step_names)
        self.assertIn("credential-model", step_names)
        self.assertIn("client-live-run", step_names)

        route_step = next(step for step in audit["required_validation_steps"] if step["name"] == "route-and-field-shape")
        self.assertIn("request path", route_step["evidence"])
        self.assertIn("response fields", route_step["evidence"])
        self.assertEqual(route_step["status"], "manual-audit-required")

    def test_cli_prints_vendor_compatibility_audit(self) -> None:
        payload = engine_compatibility.cli_json(["--print-vendor-audit"])
        document = json.loads(payload)

        self.assertIn("vendor_compatibility_audit", document)
        profiles = {entry["profile"] for entry in document["vendor_compatibility_audit"]["providers"]}
        self.assertIn("aws-s3tables", profiles)
        self.assertIn("minio-aistor", profiles)
        self.assertIn("cloudflare-r2-data-catalog", profiles)
        self.assertIn("oss-tables", profiles)

    def test_cli_prints_vendor_spark_config(self) -> None:
        payload = engine_compatibility.cli_json(
            [
                "--print-spark-config",
                "--profile",
                "aws-s3tables",
                "--region",
                "us-east-1",
                "--account-id",
                "123456789012",
                "--table-bucket",
                "analytics",
            ]
        )
        document = json.loads(payload)
        config = document["spark_config"]

        self.assertEqual(config["spark.sql.catalog.rustfs.uri"], "https://s3tables.us-east-1.amazonaws.com/iceberg")
        self.assertEqual(
            config["spark.sql.catalog.rustfs.warehouse"],
            "arn:aws:s3tables:us-east-1:123456789012:bucket/analytics",
        )
        self.assertEqual(config["spark.sql.catalog.rustfs.rest.signing-name"], "s3tables")
        self.assertNotIn("spark.sql.catalog.rustfs.s3.endpoint", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.path-style-access", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.access-key-id", config)
        self.assertNotIn("spark.sql.catalog.rustfs.s3.secret-access-key", config)

    def test_cli_prints_oss_tables_spark_config(self) -> None:
        payload = engine_compatibility.cli_json(
            [
                "--print-spark-config",
                "--profile",
                "oss-tables",
                "--endpoint",
                "https://cn-hangzhou.oss-tables.aliyuncs.com",
                "--region",
                "cn-hangzhou",
                "--account-id",
                "123456789012",
                "--table-bucket",
                "analytics",
            ]
        )
        document = json.loads(payload)
        config = document["spark_config"]

        self.assertEqual(config["spark.sql.catalog.rustfs.uri"], "https://cn-hangzhou.oss-tables.aliyuncs.com/iceberg")
        self.assertEqual(
            config["spark.sql.catalog.rustfs.warehouse"],
            "acs:osstables:cn-hangzhou:123456789012:bucket/analytics",
        )
        self.assertEqual(config["spark.sql.catalog.rustfs.rest.signing-name"], "osstables")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.endpoint"], "https://oss-cn-hangzhou.aliyuncs.com")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.access-key-id"], "rustfsadmin")
        self.assertEqual(config["spark.sql.catalog.rustfs.s3.secret-access-key"], "rustfsadmin")
        self.assertNotIn("spark.sql.catalog.rustfs.s3.path-style-access", config)

    def test_cli_spark_config_keeps_explicit_rest_overrides(self) -> None:
        payload = engine_compatibility.cli_json(
            [
                "--print-spark-config",
                "--endpoint",
                "http://127.0.0.1:9000/",
                "--rest-path",
                "/_iceberg",
                "--rest-signing-name",
                "s3tables",
            ]
        )
        document = json.loads(payload)
        config = document["spark_config"]

        self.assertEqual(config["spark.sql.catalog.rustfs.uri"], "http://127.0.0.1:9000/_iceberg")
        self.assertEqual(config["spark.sql.catalog.rustfs.rest.signing-name"], "s3tables")

    def test_cli_prints_duckdb_rest_catalog_sql(self) -> None:
        sql = engine_compatibility.cli_json(
            [
                "--print-duckdb-rest-sql",
                "--endpoint",
                "http://127.0.0.1:9000",
                "--warehouse",
                "analytics",
                "--catalog-name",
                "rustfs_compat",
                "--rest-path",
                "/_iceberg",
                "--rest-signing-name",
                "s3tables",
            ]
        )

        self.assertIn("ATTACH 'analytics' AS \"rustfs_compat\"", sql)
        self.assertIn("ENDPOINT 'http://127.0.0.1:9000/_iceberg'", sql)
        self.assertIn("SIGV4_SERVICE 's3tables'", sql)

    def test_live_conformance_harness_pins_clients_and_records_commands(self) -> None:
        harness = engine_compatibility.live_conformance_harness(
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="us-east-1",
            catalog_name="rustfs",
            namespace="smoke",
            table="events",
            rest_path="/iceberg",
            rest_signing_name="s3",
            pyiceberg_version="0.10.0",
            spark_version="3.5.4",
            iceberg_version="1.7.1",
            scala_version="2.12",
            cleanup=True,
        )

        self.assertEqual(harness["mode"], "manual-or-ci-optional")
        self.assertEqual(harness["ci_gate"], "RUSTFS_TABLE_CATALOG_LIVE_CONFORMANCE=1")
        self.assertEqual(harness["expected_results"]["row_count"], 2)
        self.assertIn("RustFS endpoint is reachable", harness["prerequisites"])

        by_client = {client["name"]: client for client in harness["clients"]}
        pyiceberg = by_client["PyIceberg"]
        self.assertEqual(pyiceberg["version"], "0.10.0")
        self.assertIn("pyiceberg[pyarrow]==0.10.0", pyiceberg["install"])
        self.assertIn("scripts/table-catalog/pyiceberg_smoke.py", pyiceberg["command"])
        self.assertIn("--replace", pyiceberg["command"])
        self.assertIn("--cleanup", pyiceberg["command"])

        spark = by_client["Spark Iceberg REST catalog"]
        self.assertEqual(spark["spark_version"], "3.5.4")
        self.assertEqual(spark["iceberg_version"], "1.7.1")
        self.assertIn("iceberg-spark-runtime-3.5_2.12:1.7.1", spark["packages"])
        self.assertIn("iceberg-aws-bundle:1.7.1", spark["packages"])
        self.assertIn("spark-sql", spark["command"])
        self.assertIn("spark.sql.catalog.rustfs.uri=http://127.0.0.1:9000/iceberg", spark["command"])
        self.assertIn("SELECT COUNT(*) AS row_count", spark["sql"])

        trino = by_client["Trino Iceberg REST catalog"]
        self.assertEqual(trino["status"], "manual-live-read-probe")
        self.assertIn("connector.name=iceberg", trino["catalog_properties"])
        self.assertIn("iceberg.catalog.type=rest", trino["catalog_properties"])
        self.assertIn("iceberg.rest-catalog.uri=http://127.0.0.1:9000/iceberg", trino["catalog_properties"])
        self.assertIn("trino", trino["command"])
        self.assertIn("SELECT COUNT(*) AS row_count", trino["sql"])
        self.assertEqual(trino["write_compatibility"], "not-claimed")

        duckdb = by_client["DuckDB Iceberg"]
        self.assertEqual(duckdb["status"], "automated-smoke")
        self.assertEqual(duckdb["version"], "1.5.5")
        self.assertIn("LOAD httpfs", duckdb["sql"])
        self.assertIn("LOAD iceberg", duckdb["sql"])
        self.assertIn("iceberg_scan", duckdb["sql"])
        self.assertIn("ATTACH 'rustfs-s3table-smoke'", duckdb["rest_catalog_sql"])
        self.assertIn("STAGE_CREATE_TABLES false", duckdb["rest_catalog_sql"])
        self.assertIn("SKIP_CREATE_TABLE_METADATA_UPDATES true", duckdb["rest_catalog_sql"])
        self.assertEqual(duckdb["rest_catalog_write_compatibility"], "single-table-automated-smoke")
        self.assertEqual(duckdb["write_compatibility"], "single-table-automated-smoke")

        snowflake = by_client["Snowflake Open Catalog / Iceberg integrations"]
        self.assertEqual(snowflake["status"], "manual-reference-probe")
        self.assertIn("CREATE OR REPLACE EXTERNAL VOLUME", snowflake["sql"])
        self.assertEqual(snowflake["live_rustfs_interoperability"], "not-claimed")

        databend = by_client["Databend"]
        self.assertEqual(databend["status"], "manual-live-s3-stage-probe")
        self.assertIn("CREATE STAGE", databend["sql"])
        self.assertIn("SELECT COUNT(*)", databend["sql"])
        self.assertEqual(databend["iceberg_rest_catalog"], "not-claimed")

    def test_live_conformance_harness_records_evidence_contract(self) -> None:
        harness = engine_compatibility.live_conformance_harness(
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="us-east-1",
            catalog_name="rustfs",
            namespace="smoke",
            table="events",
            rest_path="/iceberg",
            rest_signing_name="s3",
            pyiceberg_version="0.10.0",
            spark_version="3.5.4",
            iceberg_version="1.7.1",
            scala_version="2.12",
        )

        evidence = harness["evidence"]
        self.assertEqual(evidence["result"], "operator-recorded")
        self.assertIn("rustfs_build", evidence["required_run_metadata"])
        self.assertIn("catalog_backing", evidence["required_run_metadata"])
        self.assertIn("client_version", evidence["required_run_metadata"])
        self.assertIn("metadata_location", evidence["required_run_metadata"])
        self.assertIn("expected_status", evidence["required_run_metadata"])
        self.assertIn("observed_status", evidence["required_run_metadata"])

        table_by_client = {row["client"]: row for row in evidence["result_table_template"]}
        self.assertEqual(table_by_client["PyIceberg"]["claim_after_pass"], "automated-smoke")
        self.assertEqual(table_by_client["Spark Iceberg REST catalog"]["claim_after_pass"], "manual-live-verified")
        self.assertEqual(table_by_client["Trino Iceberg REST catalog"]["write_claim_after_pass"], "not-claimed")
        self.assertEqual(table_by_client["DuckDB Iceberg"]["claim_after_pass"], "automated-rest-catalog-smoke")
        self.assertEqual(table_by_client["DuckDB Iceberg"]["write_claim_after_pass"], "single-table-automated-smoke")
        self.assertIn("manual-live", " ".join(evidence["promotion_rules"]))
        self.assertIn("not-claimed", " ".join(evidence["promotion_rules"]))

    def test_trino_properties_include_configured_region(self) -> None:
        properties = engine_compatibility.trino_catalog_properties(
            endpoint="http://localhost:9000", warehouse="lake", access_key="reader", secret_key="secret",
            region="eu-central-1", rest_path="/iceberg", rest_signing_name="s3",
        )
        self.assertIn("s3.region=eu-central-1", properties.splitlines())
        self.assertIn("iceberg.security=read_only", properties.splitlines())

    def test_print_trino_config_selects_access_and_signing_profiles(self) -> None:
        args = ["--print-trino-config", "--region", "eu-central-1", "--warehouse", "lake",
                "--access-key", "${ENV:TEST_KEY}", "--secret-key", "${ENV:TEST_SECRET}"]
        for path, signing_name in (("/iceberg", "s3"), ("/_iceberg", "s3tables")):
            for profile, security in (([], "read_only"), (["--trino-profile", "write"], "allow_all")):
                with self.subTest(path=path, profile=profile):
                    output = engine_compatibility.cli_json([*args, "--rest-path", path, *profile])
                    properties = dict(line.split("=", 1) for line in output.splitlines())
                    self.assertEqual(properties["iceberg.security"], security)
                    self.assertEqual(properties["iceberg.rest-catalog.uri"], f"http://127.0.0.1:9000{path}")
                    self.assertEqual(properties["iceberg.rest-catalog.signing-name"], signing_name)
                    self.assertEqual(properties["iceberg.rest-catalog.warehouse"], "lake")
                    self.assertEqual(properties["s3.region"], "eu-central-1")
                    self.assertEqual(properties["s3.aws-secret-key"], "${ENV:TEST_SECRET}")

        override = engine_compatibility.cli_json([*args, "--rest-path", "/custom", "--rest-signing-name", "custom"])
        self.assertIn("iceberg.rest-catalog.signing-name=custom", override.splitlines())

    def test_write_profile_uses_trino_process_credentials_by_default(self) -> None:
        output = engine_compatibility.cli_json(["--print-trino-config", "--trino-profile", "write"])
        self.assertIn("s3.aws-access-key=${ENV:RUSTFS_ACCESS_KEY}", output.splitlines())
        self.assertIn("s3.aws-secret-key=${ENV:RUSTFS_SECRET_KEY}", output.splitlines())

    def test_legacy_trino_probe_is_read_only_on_compat_prefix(self) -> None:
        harness = json.loads(engine_compatibility.cli_json(["--print-live-conformance", "--rest-path", "/_iceberg"]))
        trino = next(c for c in harness["live_conformance"]["clients"] if c["name"] == "Trino Iceberg REST catalog")
        self.assertIn("iceberg.rest-catalog.signing-name=s3tables", trino["catalog_properties"].splitlines())
        self.assertIn("iceberg.security=read_only", trino["catalog_properties"].splitlines())
        self.assertEqual(trino["write_compatibility"], "not-claimed")

    def test_trino_write_evidence_requires_the_complete_write_smoke(self) -> None:
        record = engine_compatibility.live_conformance_evidence_record(
            client_name="Trino Iceberg REST catalog", client_version="477", scenario="trino-core-write",
            rustfs_build="test", git_sha="abc123", catalog_backing="object", endpoint="http://localhost:9000",
            warehouse="lake", rest_path="/_iceberg", namespace="test", table="events",
            metadata_location="s3://lake/metadata/v2.json", run_timestamp_utc="2026-12-12T00:00:00Z",
            operator="test", expected_status="pass", observed_status="pass", row_count=5,
            cleanup_result="unregistered-table-and-namespace", claim="single-table-write-verified",
            command="python3 scripts/table-catalog/trino_smoke.py",
        )
        operations = dict.fromkeys(engine_compatibility.TRINO_WRITE_OPERATIONS, "pass")
        record.update(operations=operations, trino_profile="write", rest_signing_name="s3tables")
        validate = engine_compatibility.validate_live_conformance_evidence
        self.assertEqual(validate(record)["claim"], "single-table-write-verified")
        for changes in (
            {"scenario": "read-count-existing-table"}, {"trino_profile": "read-only"},
            {"catalog_backing": "memory"}, {"rest_path": "/unknown"}, {"rest_signing_name": "s3"},
            {"operations": {"select-reload": "pass"}}, {"operations": {**operations, "write-denied": "fail"}},
            {"operations": {**operations, "drop-table": "pass"}}, {"row_count": 2},
            {"cleanup_result": "failed"},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                validate({**record, **changes})

    def test_live_conformance_evidence_record_validates_claim_promotion(self) -> None:
        record = engine_compatibility.live_conformance_evidence_record(
            client_name="PyIceberg",
            client_version="0.10.0",
            scenario="create-append-reload-scan-direct-rest-probes",
            rustfs_build="rustfs-test",
            git_sha="abc123",
            catalog_backing="object",
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            rest_path="/iceberg",
            namespace="smoke",
            table="events",
            metadata_location="s3://rustfs-s3table-smoke/tables/table-id/metadata/v2.metadata.json",
            run_timestamp_utc="2026-07-09T00:00:00Z",
            operator="ci",
            expected_status="pass",
            observed_status="pass",
            row_count=2,
            cleanup_result="dropped-table-and-namespace",
            claim="automated-smoke",
            command="python3 scripts/table-catalog/pyiceberg_smoke.py --cleanup",
        )

        validation = engine_compatibility.validate_live_conformance_evidence(record)

        self.assertEqual(record["schema"], "rustfs-s3tables-live-conformance-evidence")
        self.assertEqual(record["schema_version"], 1)
        self.assertEqual(validation["status"], "accepted")
        self.assertEqual(validation["claim"], "automated-smoke")
        self.assertEqual(validation["client_name"], "PyIceberg")

        for legacy in ("create-append-reload-scan", "create-append-reload-scan-backing-contracts"):
            with self.subTest(scenario=legacy):
                historical = dict(record, scenario=legacy)
                validated = engine_compatibility.validate_live_conformance_evidence(historical)
                self.assertEqual(validated["scenario"], legacy)
                self.assertNotIn("catalog_probes", historical)

    def test_backing_probe_evidence_rejects_missing_or_overstated_results(self) -> None:
        for backing in ("object",):
            for skipped in (False, True):
                for vended in (False, True):
                    with self.subTest(backing=backing, skipped=skipped, vended=vended):
                        scenario = (engine_compatibility.PYICEBERG_CORE_SCENARIO if skipped
                                    else engine_compatibility.PYICEBERG_BACKING_SCENARIO)
                        record = engine_compatibility.live_conformance_evidence_record(
                            client_name="PyIceberg", client_version="0.11.1", scenario=scenario,
                            rustfs_build="test", git_sha="abc123", catalog_backing=backing,
                            endpoint="http://127.0.0.1:9000", warehouse="lake", rest_path="/iceberg",
                            namespace="sales", table="orders", metadata_location="s3://lake/metadata/v2.json",
                            run_timestamp_utc="2026-10-14T00:00:00Z", operator="test",
                            expected_status="pass", observed_status="pass", row_count=2,
                            cleanup_result="not-requested", claim="automated-smoke", command="smoke",
                        )
                        probes = engine_compatibility.pyiceberg_catalog_probe_results(
                            backing, skipped=skipped, vended=vended
                        )
                        record.update(catalog_probes=probes, rest_signing_name="s3",
                                      credential_vending_required=vended)
                        validate = engine_compatibility.validate_live_conformance_evidence
                        self.assertEqual(validate(record)["status"], "accepted")
                        for changes in (
                            {"catalog_probes": {}},
                            {"catalog_probes": {**probes, "automatic-worker": "pass"}},
                            {"rest_signing_name": "unknown"},
                            {"credential_vending_required": "false"},
                        ):
                            with self.subTest(changes=changes), self.assertRaises(ValueError):
                                validate({**record, **changes})
                        if skipped:
                            with self.assertRaises(ValueError):
                                validate({**record, "scenario": engine_compatibility.PYICEBERG_BACKING_SCENARIO})
                        else:
                            for name in ("metadata-maintenance", "maintenance-worker-dry-run", "diagnostics", "export"):
                                broken = {**probes, name: "skipped"}
                                with self.subTest(probe=name), self.assertRaises(ValueError):
                                    validate({**record, "catalog_probes": broken})

    def test_live_conformance_evidence_rejects_missing_or_mismatched_results(self) -> None:
        record = engine_compatibility.live_conformance_evidence_record(
            client_name="Spark Iceberg REST catalog",
            client_version="3.5.4/iceberg-1.7.1",
            scenario="create-namespace-staged-ctas-refresh-count-cleanup",
            rustfs_build="rustfs-test",
            git_sha="abc123",
            catalog_backing="object",
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            rest_path="/iceberg",
            namespace="smoke",
            table="events",
            metadata_location="s3://rustfs-s3table-smoke/tables/table-id/metadata/v2.metadata.json",
            run_timestamp_utc="2026-07-09T00:00:00Z",
            operator="ci",
            expected_status="pass",
            observed_status="fail",
            row_count=0,
            cleanup_result="not-run",
            claim="manual-live-verified",
            command="spark-sql -f /tmp/rustfs-s3tables-smoke-events-spark.sql",
        )

        with self.assertRaisesRegex(ValueError, "observed_status"):
            engine_compatibility.validate_live_conformance_evidence(record)

        passing = dict(record, observed_status="pass", row_count=2)
        del passing["metadata_location"]
        with self.assertRaisesRegex(ValueError, "metadata_location"):
            engine_compatibility.validate_live_conformance_evidence(passing)

        overclaim = dict(record, observed_status="pass", row_count=2, client_name="Trino Iceberg REST catalog", claim="manual-live-write-verified")
        with self.assertRaisesRegex(ValueError, "claim"):
            engine_compatibility.validate_live_conformance_evidence(overclaim)

        unrecorded = dict(record, expected_status="pass", observed_status="pass", row_count=2, rustfs_build="operator-recorded")
        with self.assertRaisesRegex(ValueError, "rustfs_build"):
            engine_compatibility.validate_live_conformance_evidence(unrecorded)

        failed_claim = dict(record, expected_status="fail", observed_status="fail", row_count=0)
        with self.assertRaisesRegex(ValueError, "expected_status"):
            engine_compatibility.validate_live_conformance_evidence(failed_claim)

    def test_cli_prints_live_conformance_evidence_schema(self) -> None:
        payload = engine_compatibility.cli_json(["--print-live-evidence-schema"])
        document = json.loads(payload)

        schema = document["live_conformance_evidence_schema"]
        self.assertEqual(schema["schema"], "rustfs-s3tables-live-conformance-evidence")
        self.assertIn("metadata_location", schema["required_fields"])
        self.assertIn("claim", schema["required_fields"])
        self.assertEqual(schema["claim_promotion"]["Trino Iceberg REST catalog"],
                         ["manual-live-read-verified", "single-table-write-verified"])
        self.assertEqual(
            schema["claim_promotion"]["DuckDB Iceberg"],
            ["manual-live-read-verified", "automated-rest-catalog-smoke"],
        )

    def test_production_operations_guide_covers_release_boundaries(self) -> None:
        guide = engine_compatibility.production_operations_guide(
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            namespace="smoke",
            table="events",
            rest_path="/iceberg",
        )

        self.assertEqual(guide["claim_boundary"], "Iceberg REST Catalog S3 Tables implementation")
        section_by_name = {section["name"]: section for section in guide["sections"]}

        self.assertIn("live-client-conformance", section_by_name)
        self.assertIn("catalog-backup-restore", section_by_name)
        self.assertIn("maintenance-operations", section_by_name)
        self.assertIn("recovery-and-disaster-rehearsal", section_by_name)
        self.assertIn("permissions-and-credentials", section_by_name)
        self.assertIn("unsupported-claim-governance", section_by_name)

        backup_restore = section_by_name["catalog-backup-restore"]
        self.assertIn("POST /iceberg/v1/rustfs-s3table-smoke/catalog/backup", backup_restore["commands"])
        self.assertIn("idempotent", " ".join(backup_restore["pass_criteria"]))

        maintenance = section_by_name["maintenance-operations"]
        self.assertIn("quarantine", " ".join(maintenance["fail_closed_signals"]))
        self.assertIn("audit-events", " ".join(maintenance["required_evidence"]))

        unsupported = section_by_name["unsupported-claim-governance"]
        self.assertIn("full AWS S3 Tables control-plane API parity", unsupported["not_claimed"])
        self.assertNotIn("fully compatible", json.dumps(guide).lower())

    def test_production_operations_guide_threads_target_args_into_commands(self) -> None:
        guide = engine_compatibility.production_operations_guide(
            endpoint="https://rustfs.example.com",
            warehouse="lakehouse-prod",
            namespace="sales",
            table="orders",
            rest_path="/_iceberg",
        )

        live = {section["name"]: section for section in guide["sections"]}["live-client-conformance"]
        commands = "\n".join(live["commands"])

        self.assertIn("--endpoint https://rustfs.example.com", commands)
        self.assertIn("--bucket lakehouse-prod", commands)
        self.assertIn("--warehouse lakehouse-prod", commands)
        self.assertIn("--namespace sales", commands)
        self.assertIn("--table orders", commands)
        self.assertIn("--rest-path /_iceberg", commands)
        self.assertNotIn("rustfs-s3table-smoke", commands)

    def test_production_operations_guide_encodes_catalog_path_segments(self) -> None:
        guide = engine_compatibility.production_operations_guide(
            endpoint="http://127.0.0.1:9000",
            warehouse="lake bucket",
            namespace="sales/prod",
            table="orders table",
            rest_path="/_iceberg",
        )

        section_by_name = {section["name"]: section for section in guide["sections"]}
        backup_restore = section_by_name["catalog-backup-restore"]
        maintenance = section_by_name["maintenance-operations"]
        recovery = section_by_name["recovery-and-disaster-rehearsal"]
        credentials = section_by_name["permissions-and-credentials"]

        self.assertIn("POST /_iceberg/v1/lake%20bucket/catalog/backup", backup_restore["commands"])
        encoded_table_path = "/_iceberg/v1/lake%20bucket/namespaces/sales%2Fprod/tables/orders%20table"
        for commands in [maintenance["commands"], recovery["commands"], credentials["commands"]]:
            rendered = "\n".join(commands)
            self.assertIn(encoded_table_path, rendered)
            self.assertNotIn("orders table", rendered)
            self.assertNotIn("/namespaces/sales/prod/", rendered)

    def test_cli_prints_live_conformance_harness(self) -> None:
        payload = engine_compatibility.cli_json(
            [
                "--print-live-conformance",
                "--pyiceberg-version",
                "0.10.0",
                "--spark-version",
                "3.5.4",
                "--iceberg-version",
                "1.7.1",
                "--cleanup",
            ]
        )
        document = json.loads(payload)

        self.assertEqual(document["live_conformance"]["mode"], "manual-or-ci-optional")
        self.assertEqual(document["live_conformance"]["expected_results"]["row_count"], 2)
        self.assertIn("evidence", document["live_conformance"])

    def test_cli_prints_production_operations_guide(self) -> None:
        payload = engine_compatibility.cli_json(
            [
                "--print-operations-guide",
                "--warehouse",
                "rustfs-s3table-smoke",
                "--namespace",
                "smoke",
                "--table",
                "events",
            ]
        )
        document = json.loads(payload)

        self.assertEqual(
            document["production_operations_guide"]["claim_boundary"],
            "Iceberg REST Catalog S3 Tables implementation",
        )
        sections = {section["name"] for section in document["production_operations_guide"]["sections"]}
        self.assertIn("live-client-conformance", sections)
        self.assertIn("unsupported-claim-governance", sections)

    def test_live_conformance_harness_sanitizes_sql_file_path(self) -> None:
        harness = engine_compatibility.live_conformance_harness(
            endpoint="http://127.0.0.1:9000",
            warehouse="rustfs-s3table-smoke",
            access_key="rustfsadmin",
            secret_key="rustfsadmin",
            region="us-east-1",
            catalog_name="rustfs",
            namespace="sales/prod",
            table="orders 2026",
            rest_path="/iceberg",
            rest_signing_name="s3",
            pyiceberg_version="0.10.0",
            spark_version="3.5.4",
            iceberg_version="1.7.1",
            scala_version="2.12",
        )

        spark = {client["name"]: client for client in harness["clients"]}["Spark Iceberg REST catalog"]
        self.assertEqual(spark["sql_file"], "/tmp/rustfs-s3tables-sales-prod-orders-2026-spark.sql")

    def assertContainsScenario(self, entry: dict[str, object], name: str, status: str) -> None:
        scenarios = entry.get("scenarios")
        self.assertIsInstance(scenarios, list)
        for scenario in scenarios:
            if isinstance(scenario, dict) and scenario.get("name") == name:
                self.assertEqual(scenario.get("status"), status)
                return
        self.fail(f"missing scenario {name!r} in {entry.get('client')!r}")


if __name__ == "__main__":
    unittest.main()
