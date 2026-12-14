#!/usr/bin/env python3
"""Exercise the E2E build/run boundary without compiling RustFS."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import runpy
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock


class WindowsNodeSignalTests(unittest.TestCase):
    def test_cluster_launcher_enables_ctrl_c_before_starting_tests(self):
        from unittest.mock import Mock, patch

        from e2e_windows_ctrl_c import run_cluster_tests

        kernel = Mock()
        with patch("e2e_windows_ctrl_c.subprocess.call", return_value=17) as call:
            kernel.SetConsoleCtrlHandler.return_value = 0
            with self.assertRaises(OSError):
                run_cluster_tests(kernel, ["cargo", "nextest"])
            call.assert_not_called()
            kernel.SetConsoleCtrlHandler.return_value = 1
            self.assertEqual(run_cluster_tests(kernel, ["cargo", "nextest"]), 17)
            kernel.SetConsoleCtrlHandler.assert_called_with(None, False)
            self.assertEqual(call.call_args.kwargs["env"]["RUSTFS_E2E_PYTHON"], sys.executable)

    def test_only_signal_the_confirmed_private_console(self):
        import io
        from unittest.mock import Mock, patch

        from e2e_windows_ctrl_c import signal_node

        pid = os.getpid() + 1
        for members, reply in [
            ([pid], b"!"),
            ([pid, os.getpid(), 0], b"!"),
            ([pid, 0], b"!"),
            ([pid, os.getpid()], b""),
            ([pid, os.getpid()], b"!"),
        ]:
            with self.subTest(members=members, reply=reply):
                kernel = Mock()

                def process_list(buffer, capacity):
                    buffer[:] = members[:capacity] + [0] * max(0, capacity - len(members))
                    return len(members)

                kernel.GetConsoleProcessList.side_effect = process_list
                if members == [pid, os.getpid()] and reply == b"!":
                    signal_node(kernel, pid, io.BytesIO(reply), io.BytesIO())
                    kernel.GenerateConsoleCtrlEvent.assert_called_once_with(0, 0)
                else:
                    with self.assertRaises(RuntimeError), patch("e2e_windows_ctrl_c.time.monotonic", side_effect=[0, 6]):
                        signal_node(kernel, pid, io.BytesIO(reply), io.BytesIO())
                    kernel.GenerateConsoleCtrlEvent.assert_not_called()


class BinaryProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "scripts").mkdir()
        shutil.copy(Path(__file__).with_name("e2e_binary.py"), self.root / "scripts/e2e_binary.py")
        (self.root / "Cargo.toml").write_text("[workspace]\n")
        (self.root / "source.rs").write_text("original source\n")
        (self.root / ".gitignore").write_text("/target/\n/rustfs/static/\n")
        (self.root / ".agents/skills").mkdir(parents=True)
        (self.root / ".agents/skills/SKILL.md").write_text("tracked instructions\n")
        (self.root / ".claude").mkdir()
        (self.root / ".claude/skills").symlink_to(Path("../.agents/skills"), target_is_directory=True)
        subprocess.run(["git", "init", "-q", str(self.root)], check=True)
        for args in (["add", "."], ["-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "fixture"]):
            subprocess.run(["git", "-C", str(self.root), *args], check=True)
        self.commands = self.root / "target/commands"
        self.commands.mkdir(parents=True)
        cargo = self.commands / "cargo"
        cargo.write_text(f"#!{sys.executable}\n" + '''import json, os, pathlib, sys
if os.environ.get("FAKE_BUILD_FAIL"):
    raise SystemExit(23)
args = sys.argv[1:]
if args[:2] == ["nextest", "run"]:
    receipt = json.loads(pathlib.Path(os.environ["RUSTFS_E2E_BINARY_RECEIPT"]).read_text())
    assert pathlib.Path(receipt["binary"]) == pathlib.Path(os.environ["CARGO_BIN_EXE_rustfs"]).resolve()
    if os.environ.get("RUSTFS_E2E_STARTUP_CAS_BINARY"):
        assert pathlib.Path(receipt["binary"]) == pathlib.Path(os.environ["RUSTFS_E2E_STARTUP_CAS_BINARY"]).resolve()
    pathlib.Path("target/nextest-command.json").write_text(json.dumps(args))
    status = int(os.environ.get("FAKE_TEST_EXIT", "0"))
    if status == 0:
        junit = pathlib.Path("target/nextest") / args[args.index("--profile") + 1] / "junit.xml"
        junit.parent.mkdir(parents=True, exist_ok=True)
        junit.write_text("<testsuites/>")
    raise SystemExit(status)
target = pathlib.Path(args[args.index("--target-dir") + 1])
binary = target / ("release" if "--release" in args else "debug") / "rustfs"
binary.parent.mkdir(parents=True, exist_ok=True)
if not os.environ.get("FAKE_REUSE_BINARY"):
    head = os.environ["RUSTFS_E2E_BUILD_HEAD"]
    display = os.environ.get("RUSTFS_BUILD_VERSION", head[:7])
    binary.write_text(
        f"#!{sys.executable}\\nimport sys\\nassert sys.argv[1:] == ['--version']\\n"
        + f"print({'rustfs ' + display!r})\\nprint({'git commit   : ' + head!r})\\n"
    )
binary.chmod(0o755)
features = ["default", "ftps", "webdav"]
if "--features" in args:
    features.extend(args[args.index("--features") + 1].split(","))
if "full" in features:
    features.extend(["sftp", "swift", "metrics-gpu", "pyroscope"])
print(json.dumps({"reason": "compiler-artifact", "target": {"name": "rustfs", "kind": ["bin"]}, "executable": str(binary), "features": sorted(set(features))}))
if os.environ.get("FAKE_BUILD_MUTATE"):
    pathlib.Path("source.rs").write_text("changed during build")
''')
        cargo.chmod(0o755)
        rustc = self.commands / "rustc"
        rustc.write_text("#!/bin/sh\nprintf 'rustc fixture\\nhost: fixture\\n'\n")
        rustc.chmod(0o755)
        self.env = dict(os.environ, PATH=f"{self.commands}{os.pathsep}{os.environ['PATH']}")
        for name in ("CARGO_TARGET_DIR", "CARGO_BIN_EXE_rustfs", "RUSTFS_BUILD_FEATURES", "RUSTFS_E2E_BINARY_RECEIPT"):
            self.env.pop(name, None)
        self.binary = self.root / "target/debug/rustfs"
        self.sidecar = self.binary.with_name("rustfs.e2e.json")

    def invoke(self, *args, env=None):
        return subprocess.run([sys.executable, str(self.root / "scripts/e2e_binary.py"), *args], cwd=self.root, env=env or self.env, text=True, capture_output=True)

    def build(self, features=""):
        result = self.invoke("build", "--features", features)
        self.assertEqual(result.returncode, 0, result.stderr)

    def run_code(self, code="pass", features="", env=None):
        return self.invoke("run", "--features", features, "--", sys.executable, "-c", code, env=env)

    def test_build_run_and_receipt_cleanup(self):
        self.build("full,e2e-test-hooks")
        result = self.run_code("import os,pathlib; print(os.environ['RUSTFS_E2E_BINARY_RECEIPT']); assert pathlib.Path(os.environ['CARGO_BIN_EXE_rustfs']).is_file(); assert 'sftp' in os.environ['RUSTFS_BUILD_FEATURES']", "e2e-test-hooks,full")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(Path(result.stdout.strip()).exists(), "run receipts must not survive their command")
        self.assertIn("sftp", json.loads(self.sidecar.read_text())["features"])

    def test_source_changes_are_not_hidden_by_timestamps_or_head(self):
        self.build()
        path = self.root / "source.rs"
        old = path.stat()
        path.write_text("different bytes\n")
        os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
        self.assertNotEqual(self.run_code().returncode, 0)

    def test_deleted_untracked_and_ignored_embedded_inputs(self):
        for mutation in ("delete", "untracked", "static"):
            with self.subTest(mutation=mutation):
                self.build()
                path = self.root / "source.rs"
                if mutation == "delete":
                    path.unlink()
                elif mutation == "untracked":
                    (self.root / "new.rs").write_text("new source")
                else:
                    static = self.root / "rustfs/static"
                    static.mkdir(parents=True)
                    (static / "index.html").write_text("embedded content")
                self.assertNotEqual(self.run_code().returncode, 0)
                path.write_text("original source\n")

    def test_wrong_binary_features_and_manifest_fail_closed(self):
        self.build("sftp")
        self.assertNotEqual(self.run_code(features="webdav").returncode, 0)
        self.binary.write_text("old server")
        self.assertNotEqual(self.run_code(features="sftp").returncode, 0)
        self.sidecar.write_text("{}")
        self.assertNotEqual(self.run_code(features="sftp").returncode, 0)
        self.sidecar.unlink()
        self.assertNotEqual(self.run_code(features="sftp").returncode, 0)

    def test_build_failure_or_source_race_does_not_leave_a_receipt(self):
        for failure in ("FAKE_BUILD_FAIL", "FAKE_BUILD_MUTATE"):
            self.build()
            result = self.invoke("build", env=dict(self.env, **{failure: "1"}))
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(self.sidecar.exists())

    def test_cached_binary_from_previous_commit_cannot_receive_new_identity(self):
        self.build()
        previous = self.sidecar.read_bytes()
        subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.com",
                        "commit", "--allow-empty", "-qm", "same files, new commit"], cwd=self.root, check=True)
        stale = self.invoke("build", env=dict(self.env, FAKE_REUSE_BINARY="1"))
        self.assertNotEqual(stale.returncode, 0)
        self.assertIn("embedded Git commit", stale.stderr)
        self.assertFalse(self.sidecar.exists())

        # A legacy sidecar could already match the new checkout and the old binary's digest.
        outdated = json.loads(previous)
        outdated["source"]["head"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=self.root, text=True).strip()
        self.sidecar.write_text(json.dumps(outdated))
        refused = self.run_code("raise SystemExit(77)")
        self.assertNotIn(refused.returncode, (0, 77))
        self.assertIn("embedded Git commit", refused.stderr)

        result = self.invoke("build", env=dict(self.env, RUSTFS_BUILD_VERSION="release-display"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.run_code().returncode, 0)

    def test_child_failure_and_changes_during_run_fail(self):
        self.build()
        failed = self.run_code("raise SystemExit(37)")
        self.assertEqual(failed.returncode, 37, failed.stderr)
        for code in ("import pathlib; pathlib.Path('source.rs').write_text('changed while testing')", "import pathlib; pathlib.Path('target/debug/rustfs').write_text('different server')"):
            self.build()
            self.assertNotEqual(self.run_code(code).returncode, 0)

    def test_override_cannot_select_an_unverified_server(self):
        self.build()
        result = self.run_code(env=dict(self.env, CARGO_BIN_EXE_rustfs="/some/old/server"))
        self.assertNotEqual(result.returncode, 0)

    def test_external_target_isolates_builds_at_the_same_commit(self):
        # Both checkouts have the same HEAD. The second source predates the first build.
        with tempfile.TemporaryDirectory() as directory:
            peer = Path(directory) / "peer"
            target = Path(directory) / "shared"
            subprocess.run(["git", "clone", "-q", str(self.root), str(peer)], check=True)
            env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_NET_OFFLINE="true")
            env.pop("CARGO_BUILD_BUILD_DIR", None)
            for root, value in ((self.root, "first"), (peer, "other")):
                (root / "Cargo.toml").write_text('[package]\nname = "rustfs"\nversion = "0.1.0"\n')
                (root / "src").mkdir()
                (root / "src/main.rs").write_text(
                    'fn main() { println!("git commit   : {}", env!("RUSTFS_E2E_BUILD_HEAD")); '
                    'println!("{}", include_str!("../source.rs")); }'
                )
                (root / "source.rs").write_text(value)
                subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=root, env=env, check=True)
            for root, expected in ((self.root, "first"), (peer, "other"), (self.root, "first")):
                result = subprocess.run(
                    [sys.executable, "scripts/e2e_binary.py", "build"], cwd=root, env=env, text=True, capture_output=True
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                output = subprocess.check_output([target / "debug/rustfs", "--version"], text=True)
                self.assertEqual(output.splitlines()[-1], expected)

    def test_artifact_moves_between_clean_checkouts(self):
        self.build()
        with tempfile.TemporaryDirectory() as destination:
            clone = Path(destination) / "clone"
            subprocess.run(["git", "clone", "-q", str(self.root), str(clone)], check=True)
            (clone / "target/debug").mkdir(parents=True)
            shutil.copy2(self.binary, clone / "target/debug/rustfs")
            shutil.copy2(self.sidecar, clone / "target/debug/rustfs.e2e.json")
            result = subprocess.run([sys.executable, str(clone / "scripts/e2e_binary.py"), "run", "--", sys.executable, "-c", "pass"], cwd=clone, env=self.env, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_ci_build_preserves_both_manifests_and_runs_the_copied_server(self):
        from check_test_wiring import yaml_block
        from test_security_workflow import named_steps, shell_body

        source = (Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml").read_text().splitlines()
        build_steps = named_steps(yaml_block(source, "build-rustfs-debug-binary", 2))
        run_steps = named_steps(yaml_block(source, "e2e-full", 2))
        (self.root / "Cargo.lock").write_text("fixture lock\n")
        subprocess.run(["git", "add", "Cargo.lock"], cwd=self.root, check=True)
        subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "lock"], cwd=self.root, check=True)
        copied = self.root / "target/startup-cas-input/rustfs"
        env = dict(self.env, STARTUP_CAS_INPUT=str(copied.parent), RUSTFS_E2E_STARTUP_CAS_BINARY=str(copied))
        for step in (build_steps["Build debug binary"], run_steps["Preserve startup CAS binary input"]):
            result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", shell_body(step)], cwd=self.root, env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
        for name in ("rustfs.e2e.json", "rustfs.e2e-startup-cas-build.json"):
            self.assertIn("            target/debug/" + name, build_steps["Upload debug binary"])
            self.assertEqual((self.binary.parent / name).read_bytes(), (copied.parent / name).read_bytes())
        manifest = json.loads(copied.with_name("rustfs.e2e-startup-cas-build.json").read_text())
        self.assertEqual(manifest["argv"], ["python3", "scripts/e2e_binary.py", "build", "--bins", "--features", "e2e-test-hooks"])
        self.assertTrue(manifest["clean_before"] and manifest["clean_after"])
        body = next(line.removeprefix("        run: ") for line in run_steps["Run e2e full suite"] if line.startswith("        run: "))
        for status in (0, 23):
            result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", body], cwd=self.root, env=dict(env, FAKE_TEST_EXIT=str(status)), capture_output=True, text=True)
            self.assertEqual(result.returncode, status, result.stderr)
        copied.write_text("replaced preserved binary")
        result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", body], cwd=self.root, env=env, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)

    def test_nightly_workflow_builds_and_runs_matching_features(self):
        import yaml

        workflow = Path(__file__).resolve().parents[1] / ".github/workflows/e2e-replication-nightly.yml"
        doc = yaml.safe_load(workflow.read_text())
        workflow_env = {k: str(v) for k, v in (doc.get("env") or {}).items()}
        jobs = doc["jobs"]
        for job_name, expected in (("repl-nightly", set()), ("protocols-nightly", {"ftps", "webdav", "sftp"})):
            job = jobs[job_name]
            job_env = {**workflow_env, **{k: str(v) for k, v in (job.get("env") or {}).items()}}
            steps = {step["name"]: step for step in job["steps"]}
            build = next(step for name, step in steps.items() if name.startswith("Build "))
            run = next(step for name, step in steps.items() if name.startswith("Run "))
            with self.subTest(job=job_name):
                # Keep RUSTFS_BUILD_FEATURES step-scoped so ./.github/actions/setup
                # does not hash it into the shared Swatinem/rust-cache key.
                self.assertNotIn("RUSTFS_BUILD_FEATURES", job_env)
                base_env = {**self.env, **job_env}
                log_override = {"RUSTFS_E2E_LOG_DIR": str(self.root / "target/logs")}
                build_env = {**base_env, **{k: str(v) for k, v in (build.get("env") or {}).items()}, **log_override}
                run_env = {**base_env, **{k: str(v) for k, v in (run.get("env") or {}).items()}, **log_override}
                result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", build["run"]], cwd=self.root, env=build_env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                manifest = json.loads(self.sidecar.read_text())
                self.assertEqual(set(manifest["requested_features"]), expected)
                self.assertEqual(set(manifest["features"]), expected | {"default", "ftps", "webdav"})
                for status in (0, 23):
                    result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", run["run"]], cwd=self.root, env=dict(run_env, FAKE_TEST_EXIT=str(status)), capture_output=True, text=True)
                    self.assertEqual(result.returncode, status, result.stderr)
                features = run_env.get("RUSTFS_BUILD_FEATURES", "")
                result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", run["run"]], cwd=self.root, env=dict(run_env, RUSTFS_BUILD_FEATURES=features + ",unexpected-feature"), capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("build features/profile differ", result.stdout + result.stderr)

    def test_distributed_workflow_runs_both_filter_branches_with_receipts(self):
        from check_test_wiring import yaml_block
        from test_security_workflow import named_steps, shell_body

        source = (Path(__file__).resolve().parents[1] / ".github/workflows/e2e-distributed.yml").read_text().splitlines()
        steps = named_steps(yaml_block(source, "distributed", 2))
        result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", shell_body(steps["Build rustfs binary"])], cwd=self.root, env=self.env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        for selected in ("", "test(distributed::s3_basic)"):
            for status in (0, 23):
                result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", shell_body(steps["Run distributed 4-node e2e suite"])], cwd=self.root, env=dict(self.env, FILTER=selected, FAKE_TEST_EXIT=str(status)), capture_output=True, text=True)
                self.assertEqual(result.returncode, status, result.stderr)
                argv = json.loads((self.root / "target/nextest-command.json").read_text())
                self.assertEqual(argv, ["nextest", "run", "--profile", "e2e-distributed", "-p", "e2e_test", *(["-E", selected] if selected else ["--no-tests=fail"])])

    def test_target_directory_and_profile_are_explicit(self):
        env = dict(self.env, CARGO_TARGET_DIR="target/custom")
        built = self.invoke("build", "--profile", "release", env=env)
        self.assertEqual(built.returncode, 0, built.stderr)
        run = self.invoke("run", "--profile", "release", "--", sys.executable, "-c", "pass", env=env)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertNotEqual(self.invoke("run", "--", sys.executable, "-c", "pass", env=env).returncode, 0)

    def test_target_directory_cannot_hide_source_inputs(self):
        for target in (str(self.root), str(self.root / "crates"), str(self.root.parent)):
            with self.subTest(target=target):
                result = self.invoke("build", env=dict(self.env, CARGO_TARGET_DIR=target))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("CARGO_TARGET_DIR", result.stderr)
        tracked = self.root / "target/tracked.rs"
        tracked.write_text("tracked build input")
        subprocess.run(["git", "add", "-f", "target/tracked.rs"], cwd=self.root, check=True)
        self.build()
        tracked.write_text("changed tracked build input")
        self.assertNotEqual(self.run_code().returncode, 0)

    def test_unsupported_embedded_directory_links_fail_closed(self):
        self.build()
        destination = self.root / "target/embedded-assets"
        destination.mkdir()
        (destination / "index.html").write_text("untracked embedded input")
        static = self.root / "rustfs/static"
        static.mkdir(parents=True)
        (static / "linked-assets").symlink_to(destination, target_is_directory=True)
        self.assertNotEqual(self.run_code().returncode, 0)

    def test_source_inventory_compares_directory_links_using_git_paths(self):
        identity = runpy.run_path(str(self.root / "scripts/e2e_binary.py"))["source_identity"]
        before = identity()
        directory = self.root / ".agents/skills"
        (directory / "SKILL.md").write_text("changed instructions")
        self.assertNotEqual(identity(), before)
        (directory / ".gitignore").write_text("hidden.rs\n")
        identity()
        (directory / "hidden.rs").write_text("unrecorded input")
        with self.assertRaisesRegex(ValueError, r"unrecorded input: .*hidden\.rs$"):
            identity()

    def test_directory_aliases_cannot_hide_unrecorded_inputs(self):
        self.build()
        target = self.root / ".agents/skills/SKILL.md"
        target.write_text("changed instructions\n")
        self.assertNotEqual(self.run_code().returncode, 0)
        self.build()
        (target.parent / ".gitignore").write_text("hidden.rs\n")
        (target.parent / "hidden.rs").write_text("ignored build input\n")
        result = self.invoke("build")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unrecorded input", result.stderr)
        alias = self.root / ".claude/skills"
        alias.unlink()
        with tempfile.TemporaryDirectory() as external:
            alias.symlink_to(external, target_is_directory=True)
            result = self.invoke("build")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("escapes the source inventory", result.stderr)

    def test_directory_alias_indirection_is_part_of_the_identity(self):
        for name in ("first", "second"):
            directory = self.root / name
            directory.mkdir()
            (directory / "input.rs").write_text(name)
        selection = self.root / "target/selection"
        selection.symlink_to(self.root / "first", target_is_directory=True)
        (self.root / "source-alias").symlink_to("target/selection", target_is_directory=True)
        self.build()
        selection.unlink()
        selection.symlink_to(self.root / "second", target_is_directory=True)
        self.assertNotEqual(self.run_code().returncode, 0)

    def test_existing_embedded_files_and_symlink_targets_are_hashed(self):
        static = self.root / "rustfs/static"
        static.mkdir(parents=True)
        index = static / "index.html"
        index.write_text("embedded version one")
        external = self.root / "target/embedded-file"
        external.write_text("linked version one")
        (static / "linked.html").symlink_to(external)
        self.build()
        index.write_text("embedded version two")
        self.assertNotEqual(self.run_code().returncode, 0)
        self.build()
        external.write_text("linked version two")
        self.assertNotEqual(self.run_code().returncode, 0)

    def test_each_run_hashes_binary_twice_and_never_calls_cargo(self):
        script = self.root / "scripts/e2e_binary.py"
        script.write_text(script.read_text().replace("def file_hash(path):\n", "def file_hash(path):\n    if path.name == 'rustfs':\n        with (ROOT / 'target/hash-count').open('a') as count:\n            count.write('hash\\n')\n"))
        self.build()
        count = self.root / "target/hash-count"
        count.write_text("")
        result = self.run_code(env=dict(self.env, FAKE_BUILD_FAIL="1"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(count.read_text().splitlines(), ["hash", "hash"])

    def test_concurrent_build_or_run_is_rejected(self):
        self.build()
        command = [sys.executable, str(self.root / "scripts/e2e_binary.py"), "run", "--", sys.executable, "-c", "print('ready', flush=True); input()"]
        with subprocess.Popen(command, cwd=self.root, env=self.env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
            self.assertEqual(process.stdout.readline().strip(), "ready")
            try:
                for args in (("build", "--features", "sftp"), ("run", "--", sys.executable, "-c", "pass")):
                    rejected = self.invoke(*args)
                    self.assertNotEqual(rejected.returncode, 0)
                    self.assertIn("Another E2E build/run", rejected.stderr)
            finally:
                output, error = process.communicate("\n", timeout=10)
            self.assertEqual(process.returncode, 0, error + output)
        self.assertFalse(self.binary.with_name("rustfs.e2e.lock").exists())

    def test_interruption_cleans_receipt_and_releases_ownership(self):
        self.build()
        for signum in (signal.SIGINT, signal.SIGTERM):
            command = [sys.executable, str(self.root / "scripts/e2e_binary.py"), "run", "--", sys.executable, "-c", "import os; print(os.environ['RUSTFS_E2E_BINARY_RECEIPT'], flush=True); input()"]
            with subprocess.Popen(command, cwd=self.root, env=self.env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
                receipt = Path(process.stdout.readline().strip())
                self.assertTrue(receipt.is_file())
                process.send_signal(signum)
                process.communicate(timeout=10)
                self.assertNotEqual(process.returncode, 0)
            self.assertFalse(receipt.exists())
            self.assertFalse(self.binary.with_name("rustfs.e2e.lock").exists())


@unittest.skipUnless(os.name == "nt", "requires Windows Job Objects")
class WindowsJobTests(unittest.TestCase):
    def test_run_drains_owned_descendants_before_removing_receipt_and_lock(self):
        import _winapi
        import e2e_binary

        synchronize = 0x00100000
        real_command_process = e2e_binary.command_process
        unrelated = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE)
        self.addCleanup(unrelated.wait, timeout=10)
        self.addCleanup(unrelated.stdin.close)
        for error in (None, KeyboardInterrupt(), RuntimeError("fixture error")):
            with self.subTest(error=type(error).__name__), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                binary = root / "rustfs.exe"
                binary.touch()
                finish = root / "finish"
                lock = root / "rustfs.exe.e2e.lock"
                child_code = """
import json, os, pathlib, subprocess, sys, time
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], stdin=sys.stdin)
print(json.dumps([child.pid, os.environ["RUSTFS_E2E_BINARY_RECEIPT"]]), flush=True)
deadline = time.monotonic() + 10
while not pathlib.Path(sys.argv[1]).exists():
    assert time.monotonic() < deadline, "wrapper never released the fixture"
    time.sleep(0.01)
"""
                handles = []
                receipt = None

                @contextmanager
                def observe(command, **options):
                    nonlocal receipt
                    with real_command_process(command, stdout=subprocess.PIPE, text=True, **options) as process:
                        lines = process.lines()
                        pid, filename = json.loads(next(lines))
                        receipt = Path(filename)
                        self.assertTrue(receipt.is_file())
                        self.assertTrue(lock.is_file())
                        child = _winapi.OpenProcess(synchronize, False, pid)
                        handles.append(child)
                        self.assertEqual(_winapi.WaitForSingleObject(child, 0), _winapi.WAIT_TIMEOUT)
                        if error is not None:
                            raise error
                        finish.touch()
                        # The grandchild inherits stdout. The wrapper must
                        # deliver EOF without waiting for its 30-second sleep.
                        started = time.monotonic()
                        self.assertEqual(list(lines), [])
                        self.assertLess(time.monotonic() - started, 10)
                        yield process

                def invoke():
                    with e2e_binary.exclusive_binary(binary):
                        return e2e_binary.run(binary, "debug", [], [sys.executable, "-c", child_code, str(finish)])

                try:
                    with (
                        mock.patch.object(e2e_binary, "command_process", observe),
                        mock.patch.object(e2e_binary, "verify", return_value={"features": []}),
                        mock.patch.dict(os.environ, CARGO_BIN_EXE_rustfs=str(binary)),
                    ):
                        if error is None:
                            self.assertEqual(invoke(), 0)
                        else:
                            with self.assertRaises(type(error)):
                                invoke()
                    self.assertIsNotNone(receipt)
                    self.assertEqual(len(handles), 1)
                    self.assertEqual(_winapi.WaitForSingleObject(handles[0], 0), _winapi.WAIT_OBJECT_0)
                    self.assertFalse(receipt.exists())
                    self.assertFalse(lock.exists())
                    self.assertIsNone(unrelated.poll())
                finally:
                    for child in handles:
                        _winapi.CloseHandle(child)


if __name__ == "__main__":
    unittest.main()
