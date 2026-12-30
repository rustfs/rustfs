#!/usr/bin/env python3
"""Exercise S3 harness tool setup without installing packages or starting RustFS."""

from __future__ import annotations

import json
import os
import runpy
import shutil
import subprocess
import tempfile
import uuid
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import provision_alt_user as provision


SOURCE = Path(__file__).with_name("run.sh").read_text()
TOX_SETUP = SOURCE[
    SOURCE.index("# Match the weekly compatibility workflow") : SOURCE.index("# Step 9: Run ceph s3-tests")
]
PLUGIN_SETUP = SOURCE[SOURCE.index('XDIST_ARGS=""') : SOURCE.index("# Resolve config path (absolute path for tox)")]
PATH_SETUP = SOURCE[SOURCE.index("# Ensure user-level Python scripts") : SOURCE.index("# Configuration")]
INSTALLER = SOURCE[SOURCE.index("ensure_python_pip() {") : SOURCE.index('if ! command -v awscurl')]
TLS_SETUP = SOURCE[SOURCE.index("# SSE-C requires HTTPS") : SOURCE.index("# Start RustFS based on deployment mode")]
ALT_USER_PROVISIONING = SOURCE[
    SOURCE.index("s3_curl() {") : SOURCE.index("# Test S3 API readiness")
] + SOURCE[
    SOURCE.index("# Provision alt user (required by suite)") : SOURCE.index("# Step 8: Prepare s3-tests")
]


class RunnerToolsTests(unittest.TestCase):
    def test_tls_is_limited_to_local_processes(self) -> None:
        for mode, host, secure in (
            ("binary", "127.0.0.1", True),
            ("build", "localhost", True),
            ("existing", "127.0.0.1", False),
            ("docker", "127.0.0.1", False),
            ("binary", "192.0.2.1", False),
        ):
            with self.subTest(mode=mode, host=host), tempfile.TemporaryDirectory() as root:
                result = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", TLS_SETUP + 'echo "$S3_ENDPOINT $ADMIN_ENDPOINT"'],
                    env={
                        **os.environ,
                        "DEPLOY_MODE": mode,
                        "TMPDIR": root,
                        "S3_HOST": host,
                        "S3_PORT": "9000",
                        "S3_ADMIN_PORT": "19001",
                        "RUSTFS_ADMIN_ENDPOINT": "https://management.example.test:8443/",
                        "RUSTFS_ADMIN_LEGACY_ON_S3": "false",
                        "S3_ENDPOINT": f"http://{host}:9000",
                    },
                    check=True,
                    capture_output=True,
                    text=True,
                )
                scheme = "https" if secure else "http"
                admin = "https://management.example.test:8443" if mode == "existing" else f"{scheme}://127.0.0.1:19001"
                self.assertEqual(result.stdout.strip(), f"{scheme}://{host}:9000 {admin}")
                if not secure:
                    self.assertEqual(list(Path(root).iterdir()), [])
                    continue
                cert, = Path(root).glob("*/rustfs_cert.pem")
                subprocess.run(
                    ["openssl", "verify", "-CAfile", str(cert), "-verify_ip", "127.0.0.1", str(cert)],
                    check=True,
                    capture_output=True,
                )

    def test_reporter_write_failure_reaches_the_runner_as_infrastructure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifacts = root / "artifacts"
            artifacts.mkdir()
            scripts = root / "scripts" / "s3-tests"
            scripts.mkdir(parents=True)
            shutil.copy(Path(__file__).with_name("report_compat.py"), scripts)
            shutil.copy(Path(__file__).resolve().parents[1] / "junit_diff.py", scripts.parent)
            (scripts / "implemented_tests.txt").write_text("test_green\n")
            selected = artifacts / "selected-nodeids.txt"
            selected.write_text("s3tests/functional/test_s3.py::test_green\n")
            junit = artifacts / "junit.xml"
            junit.write_text('<testsuite><testcase classname="s3tests.functional.test_s3" name="test_green"/></testsuite>')
            (artifacts / "compat-report.md").mkdir()

            report_stage = SOURCE[SOURCE.index("# Step 11: Classification report and gate"):]
            log_helpers = 'log_info() { :; }\nlog_error() { printf "%s\n" "$*" >&2; }\n'
            result = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", log_helpers + report_stage],
                env={**os.environ, "SCRIPT_DIR": str(scripts), "ARTIFACTS_DIR": str(artifacts),
                     "SELECTED_NODEIDS": str(selected), "TEST_EXIT_CODE": "0", "TEST_SCOPE": "implemented",
                     "DEPLOY_MODE": "existing", "TEST_MODE": "single"},
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIn("IsADirectoryError", result.stderr)
            self.assertTrue(junit.is_file())

    def test_runner_preserves_reporter_infrastructure_exit(self) -> None:
        exit_gate = SOURCE[SOURCE.index('if [[ "${TEST_EXIT_CODE}" -ne 0 &&'):]

        for pytest_exit, report_exit, scope, expected in (
            (1, 2, "implemented", 2),
            (0, 2, "implemented", 2),
            (3, 2, "implemented", 3),
            (1, 1, "implemented", 1),
            (1, 0, "all", 0),
            (0, 0, "implemented", 0),
        ):
            with self.subTest(pytest_exit=pytest_exit, report_exit=report_exit, scope=scope):
                result = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", exit_gate],
                    env={**os.environ, "TEST_EXIT_CODE": str(pytest_exit),
                         "REPORT_EXIT_CODE": str(report_exit), "TEST_SCOPE": scope},
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, expected, result.stderr)

    def test_real_pip_installer_finds_new_user_binary_without_uv(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tools = root / "tools"
            tools.mkdir()
            python = tools / "python3"
            python.write_text(r'''#!/bin/bash
if [[ "$1" == -c ]]; then
    printf '3.12\n'
elif [[ "$*" == '-m pip --version' ]]; then
    printf 'pip 25.0\n'
elif [[ "$*" == *'tox==4.71.1'* ]]; then
    mkdir -p "$TOOL_TEST_HOME/.local/bin"
    printf '#!/bin/sh\nprintf "4.71.1 from user-site\\n"\n' > "$TOOL_TEST_HOME/.local/bin/tox"
    chmod +x "$TOOL_TEST_HOME/.local/bin/tox"
else
    exit 99
fi
''')
            python.chmod(0o755)
            awscurl = tools / "awscurl"
            awscurl.write_text("#!/bin/sh\nexit 0\n")
            awscurl.chmod(0o755)
            # Redirect only the extracted home paths into this test's sandbox.
            # Keep the real initialization and installer to exercise PATH ordering.
            script = (PATH_SETUP + INSTALLER + TOX_SETUP).replace("$HOME", "$TOOL_TEST_HOME")
            script = 'log_error() { printf "%s\\n" "$*" >&2; }\n' + script
            script += 'command -v tox\n'
            result = subprocess.run(
                ["/bin/bash", "-euo", "pipefail", "-c", script],
                env={**os.environ, "PATH": f"{tools}:/usr/bin:/bin", "TOOL_TEST_HOME": str(root)},
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), str(root / ".local/bin/tox"))

    def test_tox_version_is_enforced_before_collection(self) -> None:
        stubs = r'''
tox() {
    [[ "$TOOL_TEST_VERSION" != missing ]] || return 127
    printf '%s from /runner/tox\n' "$TOOL_TEST_VERSION"
}
install_python_package() {
    printf 'INSTALL %s\n' "$1"
    [[ "$TOOL_TEST_INSTALL" != fail ]] || return 1
    if [[ "$TOOL_TEST_INSTALL" != shadowed ]]; then
        TOOL_TEST_VERSION=4.71.1
    fi
}
log_error() { printf '%s\n' "$*" >&2; }
'''
        for version, install, expected, installs in (
            ("4.71.1", "ok", 0, 0),
            ("4.59.0", "ok", 0, 1),
            ("missing", "ok", 0, 1),
            ("4.59.0", "fail", 1, 1),
            ("4.59.0", "shadowed", 1, 1),
        ):
            with self.subTest(version=version, install=install):
                result = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", stubs + TOX_SETUP + "printf 'COLLECT\n'"],
                    env={**os.environ, "TOOL_TEST_VERSION": version, "TOOL_TEST_INSTALL": install},
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertEqual(result.stdout.count("INSTALL tox==4.71.1"), installs)
                self.assertEqual("COLLECT" in result.stdout, expected == 0)
                if install == "shadowed":
                    self.assertIn("Expected tox 4.71.1", result.stderr)

    def test_plugin_pins_preserve_serial_and_parallel_selection(self) -> None:
        for workers in ("0", "2"):
            with self.subTest(workers=workers), tempfile.TemporaryDirectory() as directory:
                requirements = Path(directory) / "requirements.txt"
                requirements.write_text("pytest\ntox\n")
                result = subprocess.run(
                    [
                        "bash", "-euo", "pipefail", "-c",
                        PLUGIN_SETUP + PLUGIN_SETUP + 'printf "%s" "$XDIST_ARGS"',
                    ],
                    cwd=directory,
                    env={**os.environ, "XDIST": workers},
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                dependencies = requirements.read_text().splitlines()
                self.assertEqual(dependencies.count("tox==4.71.1"), 1)
                self.assertEqual(dependencies.count("pytest-timeout==2.4.0"), 1)
                self.assertEqual(dependencies.count("pytest-xdist==3.8.0"), int(workers != "0"))
                expected = "" if workers == "0" else (
                    "-n 2 --dist=loadgroup -o pythonpath=../scripts/s3-tests -p rustfs_s3_scheduler"
                )
                self.assertEqual(result.stdout, expected)

    def test_only_form_posts_share_a_scope(self) -> None:
        # Exercise the scheduler without installing tox dependencies in the host Python.
        class DefaultScheduler:
            def _split_scope(self, nodeid: str) -> str:
                return "default:" + nodeid

        module = SimpleNamespace(LoadGroupScheduling=DefaultScheduler)
        with patch.dict("sys.modules", {"xdist.scheduler": module}):
            plugin = runpy.run_path(str(Path(__file__).with_name("rustfs_s3_scheduler.py")))
        scope = plugin["RustFSGroupScheduling"]()._split_scope
        prefix = "s3tests/functional/test_s3.py::"
        post = scope(prefix + "test_post_object_authenticated_request")
        self.assertEqual(post, scope(prefix + "test_post_object_upload_size_below_minimum"))
        for nodeid in (prefix + "test_put_object", prefix + "test_post_bucket", "other.py::test_post_object_a"):
            self.assertEqual(scope(nodeid), "default:" + nodeid)

    def test_only_the_reference_binary_can_select_legacy_provisioning(self) -> None:
        for kind in ("reference", "candidate"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as root:
                env = {**os.environ, "DEPLOY_MODE": "binary", "TMPDIR": root, "S3_HOST": "127.0.0.1",
                       "S3_PORT": "19000", "S3_ADMIN_PORT": "19001", "S3_ENDPOINT": "http://127.0.0.1:19000",
                       "TARGET_KIND": kind, "RUSTFS_ADMIN_LEGACY_ON_S3": "true"}
                result = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", TLS_SETUP + 'echo "$ADMIN_ENDPOINT"'],
                    env=env, check=True, capture_output=True, text=True,
                )
                port = 19000 if kind == "reference" else 19001
                self.assertEqual(result.stdout.strip(), f"https://127.0.0.1:{port}")

    def test_split_service_requires_an_explicit_management_origin(self) -> None:
        for bad in (None, "", "file:///tmp", "https://me@host", "https://host/path", "http://host:99999",
                    "http://host?query", "http://host#fragment", "http://["):
            with self.subTest(endpoint=bad):
                env = {**os.environ, "DEPLOY_MODE": "existing", "S3_HOST": "127.0.0.1",
                       "S3_ENDPOINT": "http://127.0.0.1:9000", "RUSTFS_ADMIN_LEGACY_ON_S3": "false"}
                env.pop("RUSTFS_ADMIN_ENDPOINT", None)
                if bad is None:
                    env.pop("RUSTFS_ADMIN_LEGACY_ON_S3", None)
                if bad is not None:
                    env["RUSTFS_ADMIN_ENDPOINT"] = bad
                result = subprocess.run(["bash", "-euo", "pipefail", "-c", TLS_SETUP], env=env,
                                        capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("RUSTFS_ADMIN_ENDPOINT", result.stderr)

    def test_reference_provisioning_encodes_credentials_and_stops_on_errors(self) -> None:
        stubs = r'''
log_info() { printf 'INFO %s\n' "$*"; }
log_error() { printf 'ERROR %s\n' "$*" >&2; }
curl() {
    [[ "$1" == "--disable" && "$2" == "--cacert" && "$3" == "$S3_TLS_DIR/rustfs_cert.pem" ]] || return 1
    printf 'CALL %s\n' "$*" >> "$PROVISION_LOG"
    if [[ "$FAIL_STAGE" == "add-user" && "$*" == *"/rustfs/admin/v3/add-user"* ]]; then
        printf '<Error xmlns="urn:s3"><Message>private-response</Message></Error>200'
        return 0
    fi
    if [[ "$FAIL_STAGE" == "set-policy" && "$*" == *"/set-user-or-group-policy"* ]]; then
        printf '{"message":"private-response"}403'
        printf 'private-diagnostic' >&2
        return 0
    fi
    if [[ "$FAIL_STAGE" == "redirect" ]]; then printf '307'; return 0; fi
    if [[ "$FAIL_STAGE" == "timeout" ]]; then return 28; fi
    printf '200'
}
awscurl() {
    [[ "$REQUESTS_CA_BUNDLE" == "$S3_TLS_DIR/rustfs_cert.pem" && "$1" == "--fail-with-body" ]] || return 1
    printf 'CALL %s\n' "$*" >> "$PROVISION_LOG"
    if [[ "$FAIL_STAGE" == "list-buckets" && "$*" == *"-X GET"* ]]; then
        printf '<Error><Code>InvalidAccessKeyId</Code><Message>missing</Message></Error>'
        return 0
    fi
    return 0
}
'''
        base_env = {
            **os.environ,
            "S3_HOST": "127.0.0.1",
            "S3_TLS_DIR": "/fixture",
            "REFERENCE_PROVISIONING": "true",
            "S3_ENDPOINT": "https://127.0.0.1:9000",
            "ADMIN_ENDPOINT": "https://management.example.test:8443",
            "S3_PORT": "9000",
            "S3_REGION": "us-east-1",
            "S3_ACCESS_KEY": "rustfsadmin",
            "S3_SECRET_KEY": "rustfsadmin",
            "S3_ALT_ACCESS_KEY": "alt+user&x",
            "S3_ALT_SECRET_KEY": r'alt"secret\tail',
        }
        with tempfile.TemporaryDirectory() as directory:
            call_log = Path(directory) / "calls.log"
            ok = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", stubs + ALT_USER_PROVISIONING],
                env={**base_env, "PROVISION_LOG": str(call_log), "FAIL_STAGE": "none"},
                capture_output=True,
                text=True,
            )
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertIn("Alt user provisioned successfully", ok.stdout)
            calls = call_log.read_text().splitlines()
            self.assertEqual(len(calls), 3)
            for call in calls[:2]:
                self.assertTrue(call.split()[-1].startswith("https://management.example.test:8443/rustfs/admin/v3/"))
                self.assertIn("--aws-sigv4 aws:amz:us-east-1:s3", call)
                self.assertNotIn("--location", call)
                self.assertIn("-X PUT", call)
            self.assertEqual(calls[2].split()[-1], "https://127.0.0.1:9000/")
            self.assertIn('/rustfs/admin/v3/add-user?accessKey=alt%2Buser%26x', calls[0])
            payload, _ = json.JSONDecoder().raw_decode(calls[0].split(" -d ", 1)[1])
            self.assertEqual(payload, {"secretKey": base_env["S3_ALT_SECRET_KEY"], "status": "enabled"})
            self.assertTrue(calls[1].endswith('?isGroup=false&policyName=readwrite&userOrGroup=alt%2Buser%26x'))

            for count, stage, message in (
                (1, "add-user", "Failed to add alt user"),
                (1, "timeout", "Failed to add alt user"),
                (1, "redirect", "Failed to add alt user"),
                (2, "set-policy", "Failed to set user policy"),
                (3, "list-buckets", "Alt user cannot list buckets"),
            ):
                with self.subTest(stage=stage):
                    fail_log = Path(directory) / f"fail-{stage}.log"
                    res = subprocess.run(
                        ["bash", "-euo", "pipefail", "-c", stubs + ALT_USER_PROVISIONING],
                        env={**base_env, "PROVISION_LOG": str(fail_log), "FAIL_STAGE": stage},
                        capture_output=True,
                        text=True,
                    )
                    self.assertNotEqual(res.returncode, 0)
                    self.assertIn(message, res.stderr)
                    self.assertNotIn("private-response", res.stderr + res.stdout)
                    self.assertNotIn("private-diagnostic", res.stderr + res.stdout)
                    self.assertEqual(fail_log.read_text().splitlines(), calls[:count])
                    self.assertNotIn("Alt user provisioned successfully", res.stdout)

    def test_v5_provisioning_keeps_secrets_out_of_urls_and_uses_atomic_grants(self):
        env = {
            "ADMIN_ENDPOINT": "https://admin.example.test",
            "S3_ACCESS_KEY": "admin", "S3_SECRET_KEY": "test-admin", "S3_REGION": "us-east-1",
            "S3_ALT_ACCESS_KEY": "alt+user&x", "S3_ALT_SECRET_KEY": 'alt"secret',
            "S3_TLS_DIR": "/fixture",
        }
        capabilities = {"apiVersion": "v5", "methods": ["CreateUser"], "features": ["CREATE_USER_INITIAL_ACCESS"]}
        created = {"accessKey": "alt+user&x", "status": "ENABLED", "etag": "user-generation"}
        replies = [SimpleNamespace(returncode=0, stdout=json.dumps(body).encode() + b"200")
                   for body in (capabilities, created)]
        with patch.dict(os.environ, env), patch.object(subprocess, "run", side_effect=replies) as send:
            provision.provision()
            read, write = send.call_args_list
            self.assertEqual(read.args[0][-1], "https://admin.example.test/rustfs/admin/v5/apiCapabilities")
            self.assertRegex(write.args[0][-1], r"^https://admin.example.test/rustfs/admin/v5/users\?requestId=[0-9a-f-]{36}&userId=alt%2Buser%26x$")
            for call in (read, write):
                self.assertIn("aws:amz:us-east-1:s3", call.args[0])
                self.assertIn("/fixture/rustfs_cert.pem", call.args[0])
                self.assertNotIn("--location", call.args[0])
                self.assertNotIn(env["S3_ALT_SECRET_KEY"], str(call.args[0]))
            self.assertEqual(json.loads(write.kwargs["input"]), {
                "secretKey": env["S3_ALT_SECRET_KEY"], "initialAccess": {"policies": ["policies/readwrite"]},
            })

    def test_cluster_grant_checks_generation_and_stops_on_rejection(self):
        env = {"S3_ACCESS_KEY": "root", "S3_ALT_ACCESS_KEY": "alt", "S3_ALT_SECRET_KEY": "test-secret"}
        capabilities = (200, {"apiVersion": "v5", "methods": ["CreateUser", "GetUser", "SetUserAccess"]})
        created = {"accessKey": "alt", "status": "ENABLED", "etag": "user-generation"}
        current = dict(created, accessEtag="access-before", policies=[])
        conflict = (409, {"error": {"details": [{"reason": "USER_ALREADY_EXISTS"}]}})
        assigned = dict(current, policies=["policies/readwrite"])
        with patch.dict(os.environ, env):
            responses = [capabilities, (200, created), (200, current), (200, dict(created, accessEtag="access-after"))]
            with patch.object(provision, "request", side_effect=responses) as send:
                provision.provision()
                _, create, read, write = send.call_args_list
                self.assertNotIn("initialAccess", create.args[2])
                self.assertEqual(read.args, ("GET", "users/alt?view=DETAIL"))
                self.assertEqual(write.args[:2], ("POST", "users/alt:setAccess"))
                self.assertEqual(write.args[2]["etag"], "access-before")
                self.assertEqual(write.args[2]["policies"], assigned["policies"])
                self.assertEqual(uuid.UUID(write.args[2]["requestId"]).version, 4)
            with patch.object(provision, "request", side_effect=[capabilities, conflict, (200, assigned)]) as send:
                provision.provision()
                self.assertEqual(send.call_count, 3)
            for sequence in (
                [(403, {})], [(200, {"apiVersion": "v5", "methods": ["CreateUser"]})],
                [capabilities, (409, {})], [capabilities, (503, {})], [capabilities, (307, {})],
                [capabilities, conflict, (200, current)],
                [capabilities, (200, created), (200, dict(current, etag="replacement"))],
                [capabilities, (200, created), (200, current), (403, {})],
            ):
                with self.subTest(sequence=sequence), patch.object(provision, "request", side_effect=sequence) as send:
                    with self.assertRaises(SystemExit):
                        provision.provision()
                    self.assertEqual(send.call_count, len(sequence))

    def test_ssec_plaintext_default_is_limited_to_plaintext_fixtures(self) -> None:
        setup = SOURCE[
            SOURCE.index("configure_ssec_plaintext_default() {") : SOURCE.index("# Parse command line arguments")
        ]
        excluded = {
            "DEPLOY_MODE",
            "PROJECT_ROOT",
            "RUSTFS_SSE_C_REQUIRE_TLS",
            "RUSTFS_TLS_PATH",
            "S3TESTS_CONF_TEMPLATE",
        }
        cases = (
            ("default-template-false", None, "[DEFAULT]\nis_secure = False\n", {}, "false"),
            ("relative-template-true", "template.conf", "[DEFAULT]\nIs_Secure: yes # TLS\n", {}, "unset"),
            ("absolute-template-off", "absolute", "[DEFAULT]\nis_secure = off\n", {}, "false"),
            ("template-1", "template.conf", "[DEFAULT]\nis_secure = 1\n", {}, "unset"),
            ("template-comment-then-false", "template.conf", "# is_secure = True\nis_secure = False\n", {}, "false"),
            ("missing-template", "missing.conf", None, {}, "unset"),
            ("tls-path-with-plaintext-template", "template.conf", "[DEFAULT]\nis_secure = False\n", {"RUSTFS_TLS_PATH": "/tmp/tls"}, "unset"),
            ("whitespace-tls-path", "template.conf", "[DEFAULT]\nis_secure = False\n", {"RUSTFS_TLS_PATH": "  "}, "false"),
            ("docker-ignores-host-tls-path", "template.conf", "[DEFAULT]\nis_secure = False\n", {"DEPLOY_MODE": "docker", "RUSTFS_TLS_PATH": "/tmp/tls"}, "false"),
            ("docker-keeps-template-tls", "template.conf", "[DEFAULT]\nis_secure = True\n", {"DEPLOY_MODE": "docker"}, "unset"),
            ("explicit-true", "template.conf", "[DEFAULT]\nis_secure = False\n", {"RUSTFS_SSE_C_REQUIRE_TLS": "true"}, "true"),
            ("explicit-false", "template.conf", "[DEFAULT]\nis_secure = True\n", {"RUSTFS_SSE_C_REQUIRE_TLS": "false"}, "false"),
        )
        for name, template_location, template_text, extra_env, expected in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                env = {k: v for k, v in os.environ.items() if k not in excluded}
                env["PROJECT_ROOT"] = str(root)
                template_path = root / ".github" / "s3tests" / "s3tests.conf"
                if template_location == "template.conf":
                    template_path = root / "template.conf"
                    env["S3TESTS_CONF_TEMPLATE"] = "template.conf"
                elif template_location == "missing.conf":
                    template_path = root / "missing.conf"
                    env["S3TESTS_CONF_TEMPLATE"] = "missing.conf"
                elif template_location == "absolute":
                    template_path = root / "absolute.conf"
                    env["S3TESTS_CONF_TEMPLATE"] = str(template_path)
                if template_text is not None:
                    template_path.parent.mkdir(parents=True, exist_ok=True)
                    template_path.write_text(template_text)
                env.update(extra_env)
                result = subprocess.run(
                    [
                        "bash", "-euo", "pipefail", "-c",
                        setup + 'configure_ssec_plaintext_default\nprintf "%s" "${RUSTFS_SSE_C_REQUIRE_TLS-unset}"',
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, expected)

    def test_ssec_plaintext_default_applies_to_spawned_fixture_modes(self) -> None:
        docker_start = SOURCE.index('elif [ "${DEPLOY_MODE}" = "docker" ]')
        docker_run = SOURCE.index("docker run -d --name", docker_start)
        docker_block = SOURCE[docker_start:docker_run]
        self.assertIn("configure_ssec_plaintext_default", docker_block)
        self.assertIn('-e RUSTFS_SSE_C_REQUIRE_TLS="${RUSTFS_SSE_C_REQUIRE_TLS:-true}"', SOURCE[docker_run:])
        for mode in ("binary", "build"):
            with self.subTest(mode=mode):
                start = SOURCE.index(f'elif [ "${{DEPLOY_MODE}}" = "{mode}" ]')
                end = SOURCE.index('log_info "RustFS started with PID:', start)
                self.assertIn("configure_ssec_plaintext_default", SOURCE[start:end])

if __name__ == "__main__":
    unittest.main()
