#!/usr/bin/env python3
"""Exercise server-only release commands and strict acceptance archive readers."""

from __future__ import annotations

import io
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
import tarfile

SCRIPT_DIR = str(Path(__file__).resolve().parent)
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)
sys.path.insert(0, str(Path(SCRIPT_DIR) / "release"))

from ci_gate import workflow_document
from test_candidate import inputs as candidate_inputs
from test_manual_main_packages import git_head, output_map, run_git
from test_security_workflow import named_steps, shell_body, yaml_block

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / '.github/workflows/build.yml').read_text()
STEPS = named_steps(yaml_block(SOURCE.splitlines(), 'build-rustfs', 2))
MATRIX = json.loads(re.search(r"all='(\{.*?\})'", SOURCE, re.S)[1])['include']
CATALOG = ('rustfs.cpu-symbol-catalog.json', 'rustfs.cpu-symbol-catalog.sha256')
EXTRACTORS = (
    ('connect-diagnostic-schedule-acceptance.yml', 'diagnostic-schedule', 'Extract the verified official binary'),
    ('connect-health-service-acceptance.yml', 'health-service', 'Extract only the verified official service binary'),
    ('connect-profile-memory-acceptance.yml', 'profile-memory', 'Extract only the verified official service binary'),
    ('connect-top-disk-acceptance.yml', 'top-disk', 'Extract only the verified official service binary'),
)


def render(script, target, package='package.zip'):
    context = {f'matrix.{key}': str(value).lower() if isinstance(value, bool) else str(value) for key, value in target.items()}
    context['steps.package.outputs.package_file'] = package
    return re.sub(r'\$\{\{\s*(.*?)\s*\}\}', lambda match: context[match[1]], script)


def archive(path, members, binary):
    with zipfile.ZipFile(path, 'w') as package:
        for name in members:
            entry = zipfile.ZipInfo(name)
            entry.external_attr = (0o100755 if name == 'rustfs' else 0o100644) << 16
            package.writestr(entry, binary if name == 'rustfs' else b'fixture')


class ReleaseBuildTests(unittest.TestCase):
    def test_arm_musl_selects_lld_and_preserves_existing_rustflags(self):
        setup = next(step for step in workflow_document(SOURCE)['jobs']['build-rustfs']['steps']
                     if step.get('uses') == './.github/actions/setup')
        selector = setup['with'].get('install-fast-linker', 'false')
        match = re.fullmatch(r"\$\{\{ matrix.target == '([^']+)' \}\}", selector)
        self.assertIsNotNone(match, 'Native ARM musl must opt in to the shared linker setup')
        for target in MATRIX:
            self.assertEqual(target['target'] == match[1], target['target_id'] == 'linux-aarch64-musl')

        shared = workflow_document((ROOT / '.github/actions/setup/action.yml').read_text())
        body = next(step['run'] for step in shared['runs']['steps']
                    if step.get('name') == 'Install fast linker (lld) and configure RUSTFLAGS (Ubuntu)')
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'github-env'
            calls = Path(directory) / 'apt-calls'
            script = 'sudo() { printf "%s\\n" "$*" >> "$APT_CALLS"; };\n' + body
            result = subprocess.run(['bash', '-e', '-o', 'pipefail', '-c', script],
                                    env={**os.environ, 'GITHUB_ENV': str(output), 'APT_CALLS': str(calls),
                                         'RUSTFLAGS': '-C target-feature=+crt-static'},
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('install -y lld', calls.read_text())
            self.assertEqual(output.read_text().strip(),
                             'RUSTFLAGS=-C target-feature=+crt-static -C link-arg=-fuse-ld=lld -C link-arg=-Wl,--threads=2')

    def test_console_selection_uses_the_build_source_or_frozen_manifest(self):
        manual = (ROOT / ".github/workflows/manual-main-packages.yml").read_text()
        build_steps = workflow_document(SOURCE)["jobs"]["prepare-build-inputs"]["steps"]
        manual_steps = workflow_document(manual)["jobs"]["prepare"]["steps"]
        build = next(step for step in build_steps if step.get("id") == "inputs")
        package = next(step for step in manual_steps if step.get("id") == "inputs")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            run_git(root, "init", "-b", "main")
            run_git(root, "config", "user.name", "Build Tests")
            run_git(root, "config", "user.email", "build@example.invalid")
            run_git(root, "config", "commit.gpgsign", "false")
            run_git(root, "commit", "--allow-empty", "-m", "pre-lock")
            legacy = git_head(root)
            lock = root / ".config/console.lock.json"
            lock.parent.mkdir()
            for tag, digest in (("v0.1.51", "a" * 64), ("v0.1.53", "b" * 64)):
                lock.write_text(json.dumps({"schema": 1, "tag": tag, "asset": f"rustfs-console-{tag}.zip", "sha256": digest}))
                run_git(root, "add", ".config/console.lock.json")
                run_git(root, "commit", "-m", tag)
            source = run_git(root, "rev-parse", "HEAD^").stdout.strip()
            main = git_head(root)

            recipe = root / "scripts/release/candidate.py"
            recipe.parent.mkdir(parents=True)
            recipe.write_bytes((ROOT / "scripts/release/candidate.py").read_bytes())
            for name, command in (("rustup", "exit 0"), ("rustc", "echo rustc 1.96.0"), ("gh", "touch gh-called; exit 1")):
                stub = root / name
                stub.write_text(f"#!/bin/sh\n{command}\n")
                stub.chmod(0o755)

            output = root / "github-output"
            frozen = candidate_inputs()
            expected = {"tag": "v0.1.51", "name": "rustfs-console-v0.1.51.zip", "sha256": "a" * 64,
                        "url": "https://github.com/rustfs/console/releases/download/v0.1.51/rustfs-console-v0.1.51.zip"}
            for case, step, revision, manifest, console in (
                ("build", build, source, "", expected),
                ("manual", package, source, "", expected),
                ("frozen", build, main, json.dumps(frozen), frozen["console"]),
                ("unlocked build", build, legacy, "", None),
                ("unlocked manual", package, legacy, "", None),
            ):
                with self.subTest(case=case):
                    output.write_text("")
                    (root / "gh-called").unlink(missing_ok=True)
                    env = {"PATH": f"{root}{os.pathsep}{os.environ['PATH']}", "GITHUB_OUTPUT": str(output),
                           "GITHUB_SHA": main if step is package else revision}
                    if step is package:
                        self.assertEqual(step["env"].get("SOURCE_SHA"), "${{ steps.source.outputs.source_sha }}")
                        env["SOURCE_SHA"] = revision
                    else:
                        self.assertEqual(step["env"].get("CANDIDATE_MANIFEST"), "${{ inputs.candidate_manifest }}")
                        env["CANDIDATE_MANIFEST"] = manifest
                    result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", step["run"]],
                                            cwd=root, env=env, text=True, capture_output=True, timeout=15)
                    self.assertFalse((root / "gh-called").exists(), "Console selection must not query GitHub")
                    values = output_map(output.read_text())
                    if console is None:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn(".config/console.lock.json", result.stderr)
                        self.assertNotIn("console", values)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(json.loads(values["console"]), console)
                        self.assertEqual(values["toolchain"], frozen["toolchain"] if manifest else "1.96.0")

    def test_candidate_callers_and_all_nested_build_jobs_stay_read_only(self):
        read_only = {"actions": "read", "contents": "read"}
        build = workflow_document(SOURCE)
        self.assertEqual(build["permissions"], read_only)
        for name, job in build["jobs"].items():
            with self.subTest(build_job=name):
                permissions = job.get("permissions", build["permissions"])
                self.assertIsInstance(permissions, dict)
                self.assertLessEqual(permissions.items(), read_only.items())

        for workflow, name in (("release-candidate.yml", "linux"), ("release-complete.yml", "desktop")):
            with self.subTest(workflow=workflow):
                caller = workflow_document((ROOT / ".github/workflows" / workflow).read_text())
                self.assertEqual(caller["permissions"], read_only)
                job = caller["jobs"][name]
                self.assertEqual(job["uses"], "./.github/workflows/build.yml")
                self.assertEqual(job.get("permissions", caller["permissions"]), read_only)

    def test_every_matrix_target_builds_only_server(self):
        mock_cargo = r'''
cargo() {
  printf '%q ' "$@" >> cargo-call
  printf '\n' >> cargo-call
  printf '%s\n' "${RUSTFLAGS:-}" > cargo-rustflags
  local file="target/$BUILD_TARGET/release/rustfs"
  if [[ "$BUILD_TARGET" == *-windows-msvc ]]; then file+='.exe'; fi
  mkdir -p "$(dirname "$file")"
  cat > "$file" <<'BIN'
#!/usr/bin/env bash
printf 'build target : %s\nbuild os     : %s\nrust channel : stable-%s\n' "$BUILD_TARGET" "$BUILD_OS" "$BUILD_TARGET"
BIN
  chmod +x "$file"
}
'''
        for target in MATRIX:
            with self.subTest(target=target['target_id']), tempfile.TemporaryDirectory() as directory:
                path = Path(directory)
                (path / 'rustfs').mkdir()
                (path / 'rustfs/build.rs').touch()
                (path / 'scripts/release').mkdir(parents=True)
                (path / 'scripts/release/check_glibc.py').write_bytes((ROOT / 'scripts/release/check_glibc.py').read_bytes())
                (path / 'tools').mkdir()
                readelf = path / 'tools/readelf'
                readelf.write_text("#!/bin/sh\nprintf '%s\\n' 'Version needs section:' 'Name: GLIBC_2.30'\n")
                readelf.chmod(0o755)
                script = mock_cargo + render(shell_body(STEPS['Build RustFS']), target)
                environment = {**os.environ, 'BUILD_TYPE': 'development', 'VERSION': 'dev-1234567',
                               'TARGET_ID': target['target_id'], 'BUILD_TARGET': target['target'],
                               'BUILD_OS': target['platform'] + '-' + target['target'].split('-')[0],
                               'RUSTFLAGS': target['rustflags'],
                               'PATH': str(path / 'tools') + os.pathsep + os.environ['PATH']}
                result = subprocess.run(['bash', '-e', '-o', 'pipefail', '-c', script], cwd=path,
                                        env=environment, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                calls = (path / 'cargo-call').read_text().splitlines()
                self.assertEqual(len(calls), 1)
                args = shlex.split(calls[0])
                self.assertEqual(args[0], 'zigbuild' if target['cross'] else 'build')
                self.assertIn('--release', args)
                self.assertNotIn('--profile', args)
                self.assertEqual(args[args.index('--bin') + 1], 'rustfs')
                self.assertNotIn('rustfs-cli', args)
                self.assertIn('--locked', args)
                expected_target = target['target'] + ('.' + target['glibc'] if target['glibc'] else '')
                self.assertEqual(args[args.index('--target') + 1], expected_target)
                if target['features']:
                    self.assertEqual(args[args.index('--features') + 1], target['features'])
                if target['glibc']:
                    self.assertEqual(args[args.index('--config') + 1], 'profile.release.strip="none"')
                self.assertEqual((path / 'cargo-rustflags').read_text().strip(), '')
                self.assertEqual(list(path.glob('rustfs-debug-symbols-*')), [])

    def test_candidate_builds_use_production_profile_and_extract_debug_symbols(self):
        mock_cargo = r'''
cargo() {
  printf '%q ' "$@" >> cargo-call
  printf '\n' >> cargo-call
  printf '%s\n' "${RUSTFLAGS:-}" > cargo-rustflags
  local dir="target/$BUILD_TARGET/production"
  local file="$dir/rustfs"
  if [[ "$BUILD_TARGET" == *-windows-msvc ]]; then file+='.exe'; fi
  mkdir -p "$dir"
  cat > "$file" <<'BIN'
#!/usr/bin/env bash
printf 'build target : %s\nbuild os     : %s\nrust channel : stable-%s\n' "$BUILD_TARGET" "$BUILD_OS" "$BUILD_TARGET"
BIN
  chmod +x "$file"
  if [[ "$BUILD_TARGET" == "aarch64-apple-darwin" ]]; then
    mkdir -p "$dir/rustfs.dSYM/Contents/Resources/DWARF"
    printf 'dwarf-fixture\n' > "$dir/rustfs.dSYM/Contents/Resources/DWARF/rustfs"
  elif [[ "$BUILD_TARGET" == "x86_64-pc-windows-msvc" ]]; then
    printf 'pdb-fixture\n' > "$dir/rustfs.pdb"
  fi
}
'''
        version = '1.2.3'
        for target in MATRIX:
            with self.subTest(target=target['target_id']), tempfile.TemporaryDirectory() as directory:
                path = Path(directory)
                (path / 'rustfs').mkdir()
                (path / 'rustfs/build.rs').touch()
                (path / 'scripts/release').mkdir(parents=True)
                (path / 'scripts/release/check_glibc.py').write_bytes((ROOT / 'scripts/release/check_glibc.py').read_bytes())
                tools = path / 'tools'
                tools.mkdir()
                (tools / 'readelf').write_text("#!/bin/sh\nprintf '%s\\n' 'Version needs section:' 'Name: GLIBC_2.30'\n")
                (tools / 'readelf').chmod(0o755)
                (tools / 'objcopy').write_text(
                    "#!/usr/bin/env bash\n"
                    "printf '%q ' \"$@\" >> objcopy-calls\n"
                    "printf '\\n' >> objcopy-calls\n"
                    "if [[ \"$1\" == \"--only-keep-debug\" ]]; then\n"
                    "  cp \"$2\" \"$3\"\n"
                    "fi\n"
                )
                (tools / 'objcopy').chmod(0o755)
                (tools / 'strip').write_text(
                    "#!/usr/bin/env bash\n"
                    "printf '%q ' \"$@\" >> strip-calls\n"
                    "printf '\\n' >> strip-calls\n"
                )
                (tools / 'strip').chmod(0o755)
                script = mock_cargo + render(shell_body(STEPS['Build RustFS']), target)
                environment = {**os.environ, 'BUILD_TYPE': 'candidate', 'VERSION': version,
                               'TARGET_ID': target['target_id'], 'BUILD_TARGET': target['target'],
                               'BUILD_OS': target['platform'] + '-' + target['target'].split('-')[0],
                               'RUSTFLAGS': {'linux-x86_64-musl': '-C target-feature=+crt-static',
                                             'linux-aarch64-musl': '-C link-arg=-fuse-ld=lld -C link-arg=-Wl,--threads=2'}.get(target['target_id'], ''),
                               'PATH': str(tools) + os.pathsep + os.environ['PATH']}
                result = subprocess.run(['bash', '-e', '-o', 'pipefail', '-c', script], cwd=path,
                                        env=environment, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)

                calls = (path / 'cargo-call').read_text().splitlines()
                self.assertEqual(len(calls), 1)
                args = shlex.split(calls[0])
                self.assertEqual(args[0], 'zigbuild' if target['cross'] else 'build')
                self.assertNotIn('--release', args)
                self.assertEqual(args[args.index('--profile') + 1], 'production')
                self.assertNotIn('profile.release.strip="none"', args)

                rustflags = (path / 'cargo-rustflags').read_text().strip()
                if target['platform'] in ('linux', 'macos'):
                    self.assertIn('-C force-frame-pointers=yes', rustflags)
                    if target['target_id'] == 'linux-x86_64-musl':
                        self.assertEqual(rustflags, '-C target-feature=+crt-static -C force-frame-pointers=yes')
                    elif target['target_id'] == 'linux-aarch64-musl':
                        self.assertEqual(rustflags, '-C link-arg=-fuse-ld=lld -C link-arg=-Wl,--threads=2 -C force-frame-pointers=yes')
                else:
                    self.assertNotIn('-C force-frame-pointers=yes', rustflags)

                if target['platform'] == 'linux':
                    expected_bin = f"target/{target['target']}/production/rustfs"
                    objcopy_calls = [shlex.split(line) for line in (path / 'objcopy-calls').read_text().splitlines()]
                    self.assertEqual(objcopy_calls, [
                        ['--only-keep-debug', expected_bin, f'{expected_bin}.debug'],
                        [f'--add-gnu-debuglink={expected_bin}.debug', expected_bin],
                    ])
                    strip_calls = [shlex.split(line) for line in (path / 'strip-calls').read_text().splitlines()]
                    self.assertEqual(strip_calls, [['--strip-debug', expected_bin]])
                    self.assertTrue((path / f'{expected_bin}.debug').is_file())
                    archive_path = path / f"rustfs-debug-symbols-{target['target_id']}-{version}.tar.gz"
                    self.assertTrue(archive_path.is_file())
                    self.assertTrue((path / f'{archive_path.name}.sha256').is_file())
                    with tarfile.open(archive_path, 'r:gz') as tar:
                        members = [name for name in tar.getnames() if not name.startswith('._')]
                        self.assertEqual(members, ['rustfs.debug'])
                elif target['platform'] == 'macos':
                    self.assertEqual(args[args.index('--config') + 1], 'profile.production.split-debuginfo="packed"')
                    expected_bin = f"target/{target['target']}/production/rustfs"
                    strip_calls = [shlex.split(line) for line in (path / 'strip-calls').read_text().splitlines()]
                    self.assertEqual(strip_calls, [['-S', expected_bin]])
                    archive_path = path / f"rustfs-debug-symbols-{target['target_id']}-{version}.dSYM.tar.gz"
                    self.assertTrue(archive_path.is_file())
                    self.assertTrue((path / f'{archive_path.name}.sha256').is_file())
                    with tarfile.open(archive_path, 'r:gz') as tar:
                        self.assertTrue(any(name.startswith('rustfs.dSYM') for name in tar.getnames()))
                elif target['platform'] == 'windows':
                    archive_path = path / f"rustfs-debug-symbols-{target['target_id']}-{version}.pdb.zip"
                    self.assertTrue(archive_path.is_file())
                    self.assertTrue((path / f'{archive_path.name}.sha256').is_file())
                    with zipfile.ZipFile(archive_path) as zf:
                        self.assertEqual(zf.namelist(), ['rustfs.pdb'])

    def test_upload_artifacts_separates_debug_symbols_from_release_packages(self):
        step_order = list(STEPS.keys())
        self.assertLess(
            step_order.index('Upload debug symbols to GitHub artifacts'),
            step_order.index('Upload to GitHub artifacts'),
            'debug symbols must upload before the candidate package marks the platform reusable',
        )
        upload_pkg = '\n'.join(STEPS['Upload to GitHub artifacts'])
        self.assertIn('!rustfs-debug-symbols-*', upload_pkg)
        upload_dbg = '\n'.join(STEPS['Upload debug symbols to GitHub artifacts'])
        self.assertIn("needs.build-check.outputs.build_type == 'candidate'", upload_dbg)
        self.assertIn("needs.build-check.outputs.build_type == 'release'", upload_dbg)
        self.assertIn("needs.build-check.outputs.build_type == 'prerelease'", upload_dbg)
        self.assertIn('name: debug-symbols-${{ matrix.target_id }}-${{ needs.build-check.outputs.version }}', upload_dbg)
        self.assertIn('path: rustfs-debug-symbols-*', upload_dbg)
        self.assertIn('overwrite: true', upload_dbg)
        self.assertIn('retention-days: 30', upload_dbg)

    def test_packaged_linux_server_and_catalog_members(self):
        binary = b'#!/bin/sh\necho rustfs-fixture\n'
        for libc in ('gnu', 'musl'):
            target = next(item for item in MATRIX if item['target_id'] == f'linux-x86_64-{libc}')
            expected = ['rustfs', *CATALOG] if libc == 'gnu' else ['rustfs']
            for members, valid in ((expected, True), (expected + ['rustfs-cli'], False)):
                with self.subTest(libc=libc, members=members), tempfile.TemporaryDirectory() as directory:
                    path = Path(directory)
                    archive(path / 'package.zip', members, binary)
                    script = render(shell_body(STEPS['Verify packaged Linux binary']), target)
                    result = subprocess.run(['bash', '-e', '-o', 'pipefail', '-c', script], cwd=path,
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, valid, result.stderr)

    def test_actual_acceptance_extractors_keep_strict_members(self):
        source_sha = '0123456789abcdef' * 2 + '01234567'
        package_name = f'rustfs-linux-x86_64-gnu-dev-{source_sha[:7]}.zip'
        header = bytearray(20)
        header[:7] = b'\x7fELF\x02\x01\x01'
        header[18:20] = b'\x3e\x00'
        valid_members = ['rustfs', *CATALOG]
        cases = ((valid_members, True), (['rustfs'], False), (valid_members + ['rustfs-cli'], False),
                 (valid_members + ['../extra'], False))
        for workflow, job_name, step in EXTRACTORS:
            source = (ROOT / '.github/workflows' / workflow).read_text()
            job = yaml_block(source.splitlines(), job_name, 2)
            body = shell_body(named_steps(job)[step])
            python = body.split("python3 - <<'PY'\n", 1)[1].split('\nPY', 1)[0]
            for members, valid in cases:
                with self.subTest(workflow=workflow, members=members), tempfile.TemporaryDirectory() as directory:
                    path = Path(directory)
                    archive(path / package_name, members, bytes(header))
                    with zipfile.ZipFile(path / 'official-artifact.zip', 'w') as outer:
                        outer.write(path / package_name, package_name)
                    result = subprocess.run([sys.executable, '-c', python], cwd=path,
                                            env={**os.environ, 'SOURCE_SHA': source_sha}, capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, valid, result.stderr)
                    if valid:
                        self.assertEqual((path / 'binary/rustfs').read_bytes(), bytes(header))


if __name__ == '__main__':
    unittest.main()
