"""Build development assets from a fixed Console revision and check the embedded client."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import urllib.request
import zipfile

import candidate

ROOT = Path(__file__).resolve().parents[2]
STATIC = ROOT / "rustfs" / "static"
CONSOLE = "538579d612a9a571fe61b7f1db37a9631207c474"


# Compatibility builds can target a server that predates the V5 listener.
HISTORICAL_URL = "https://github.com/rustfs/console/releases/download/v0.1.53/rustfs-console-v0.1.53.zip"
HISTORICAL_SHA256 = "689aa9106e950379822a32cbf9f1ce727749461ae6f6f62122b3169d7a1e3a2b"


def supports_v5(source_sha):
    if not re.fullmatch(r"[a-f0-9]{40}", source_sha):
        raise ValueError("expected a full RustFS source commit")
    cli = subprocess.check_output(["git", "show", source_sha + ":rustfs/src/config/cli.rs"])
    return b"pub admin_legacy_on_s3:" in cli


def install_release(destination, url, digest):
    if destination.exists() and any(p.name != ".gitkeep" for p in destination.iterdir()):
        raise ValueError("Move existing rustfs/static assets aside before installing the Console")
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / "console.zip"
        with urllib.request.urlopen(url, timeout=90) as response, archive.open("wb") as out:
            shutil.copyfileobj(response, out)
        if hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
            raise ValueError("Console digest mismatch")
        with zipfile.ZipFile(archive) as z:
            if "index.html" not in z.namelist():
                raise ValueError("Console export is incomplete")
            for member in z.namelist():
                if member.startswith("/") or ".." in member.split("/") or "\\" in member or ":" in member:
                    raise ValueError("unsafe Console archive member")
            z.extractall(destination)


def check_assets(root):
    if not (root / "index.html").is_file() or not (root / "index.html").stat().st_size:
        raise ValueError("Console is missing index.html")
    missing = {b"/rustfs/admin/v5/apiCapabilities", b"/rustfs/admin/v5/account:checkPermissions",
               b"/rustfs/admin/auth/v5/oidc"}
    for path in root.rglob("*.js"):
        code = path.read_bytes()
        if re.search(rb"/(?:rustfs|minio)/admin/v[34]\b", code):
            raise ValueError(f"legacy Admin dependency in Console bundle {path.name}")
        missing = {route for route in missing if route not in code}
    if missing:
        raise ValueError("Console is missing required Admin V5 operations")


def build(destination, *, commit, e2e_port=None):
    # Do not overlay two Next.js exports or delete a developer's custom static files.
    if destination.exists() and any(p.name != ".gitkeep" for p in destination.iterdir()):
        raise ValueError("Move existing rustfs/static assets aside before rebuilding the Console")
    with tempfile.TemporaryDirectory() as tmp:
        source = Path(tmp) / "console"
        subprocess.run(["git", "init", "--quiet", source], check=True)
        subprocess.run(["git", "fetch", "--quiet", "--depth=1", "https://github.com/rustfs/console.git", commit],
                       cwd=source, check=True)
        subprocess.run(["git", "checkout", "--quiet", "--detach", commit], cwd=source, check=True)
        # Build without the release credentials or user-supplied Next.js endpoint overrides.
        env = {key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR", "TMP", "TEMP", "SystemRoot", "USERPROFILE",
                                                "APPDATA", "LOCALAPPDATA", "COMSPEC", "PATHEXT") if key in os.environ}
        env["NEXT_TELEMETRY_DISABLED"] = "1"
        if e2e_port is not None:
            # The Playwright fixture serves static files without server-injected metadata.
            if not 1 <= e2e_port <= 65535:
                raise ValueError("invalid E2E data port")
            env["NEXT_PUBLIC_S3_ENDPOINT"] = env["NEXT_PUBLIC_STS_ENDPOINT"] = f"http://127.0.0.1:{e2e_port}"
        npm = shutil.which("npm")
        if not npm:
            raise ValueError("Node.js 22 and npm are required to build Console assets")
        subprocess.run([npm, "install", "--prefix", tmp, "--ignore-scripts", "--no-fund", "--no-audit",
                        "pnpm@12.31.0"], cwd=tmp, env=env, check=True)
        pnpm = Path(tmp) / "node_modules" / "pnpm" / "bin" / "pnpm.mjs"
        for command in ("ci", "build"):
            subprocess.run(["node", pnpm, command], cwd=source, env=env, check=True)
        check_assets(source / "out")
        shutil.copytree(source / "out", destination, dirs_exist_ok=True)
        print(f"Installed Console {commit}")


def prepare(destination, pin, *, replace=False):
    """Stage and check the entire export before moving an existing one."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.is_symlink() or (destination.exists() and not destination.is_dir()):
        raise ValueError("Console destination must be a directory")
    occupied = destination.exists() and any(p.name != ".gitkeep" for p in destination.iterdir())
    if occupied and not replace:
        raise ValueError("Move existing Console assets aside or request a forced update")
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        staged = Path(tmp) / "static"
        if "commit" in pin:
            build(staged, commit=pin["commit"])
        else:
            install_release(staged, pin["url"], pin["sha256"])
            check_assets(staged)
        if destination.exists() and not occupied:
            shutil.copytree(staged, destination, dirs_exist_ok=True)
            return
        if not occupied:
            staged.rename(destination)
            return
        backup = Path(tempfile.mkdtemp(prefix="console-backup-", dir=destination.parent)) / "static"
        destination.rename(backup)
        try:
            staged.rename(destination)
        except OSError:
            backup.rename(destination)
            raise
        print(f"Previous Console preserved in {backup}")


def published(tag):
    if tag != "latest" and not candidate.CONSOLE_TAG.fullmatch(tag):
        raise ValueError("invalid Console version")
    selected = "latest" if tag == "latest" else "tags/" + (tag if tag.startswith("v") else "v" + tag)
    release = candidate.command(["gh", "api", "--hostname", "github.com", f"repos/rustfs/console/releases/{selected}"])
    asset = candidate.console_asset(candidate.decode_json(release))
    if selected != "latest" and selected != "tags/" + asset["tag"]:
        raise ValueError("Console release differs from the requested tag")
    return asset


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-tag", help="Select a published ZIP for an explicit local build")
    parser.add_argument("--replace", action="store_true", help="Preserve the old export before replacing it")
    parser.add_argument("--reuse", action="store_true", help="Verify an existing local export before reuse")
    parser.add_argument("--check", action="store_true", help="Verify the extracted, digest-checked release")
    parser.add_argument("--source-sha", help="Use the Console compatible with this checked-out server source")
    parser.add_argument("--allow-unlocked-history", action="store_true",
                        help="Nightly only: use the fixed historical ZIP for pre-V5 sources without a lock")
    parser.add_argument("--destination", type=Path, default=STATIC)
    parser.add_argument("--verify-endpoint", help="Exercise the packaged Console on the local management listener")
    parser.add_argument("--e2e-port", type=int, help="Loopback data port for the isolated Playwright fixture")
    args = parser.parse_args()
    if args.e2e_port is not None and args.destination.resolve() == STATIC.resolve():
        parser.error("E2E endpoint overrides require a separate output directory")
    if (args.release_tag or args.replace) and (args.source_sha or args.check or args.reuse or args.verify_endpoint
                                               or args.e2e_port is not None):
        parser.error("Local Console selection cannot override a source or verification mode")
    destination = args.destination
    v5 = not args.source_sha or supports_v5(args.source_sha)
    if args.verify_endpoint:
        if v5:
            from verify import no_proxy_opener, verify_console_api_contract

            verify_console_api_contract(no_proxy_opener(), args.verify_endpoint, "console-smoke", "console-smoke-secret")
    elif not v5:
        if not args.check:
            pinned = subprocess.check_output(["git", "ls-tree", args.source_sha, "--", candidate.CONSOLE_LOCK])
            if args.allow_unlocked_history and not pinned:
                install_release(destination, HISTORICAL_URL, HISTORICAL_SHA256)
            else:
                pin = candidate.pinned_console(args.source_sha, Path.cwd())
                if "commit" in pin:
                    parser.error("Pre-V5 servers require a published Console ZIP")
                install_release(destination, pin["url"], pin["sha256"])
    elif args.check or (args.reuse and (destination / "index.html").exists()):
        check_assets(destination)
    else:
        if args.e2e_port is not None:
            build(destination, commit=CONSOLE, e2e_port=args.e2e_port)
        else:
            if args.release_tag:
                pin = published(args.release_tag)
            elif args.source_sha:
                pin = candidate.pinned_console(args.source_sha, Path.cwd())
            else:
                pin = candidate.console_from_lock(candidate.read_json(ROOT / candidate.CONSOLE_LOCK))
            prepare(destination, pin, replace=args.replace)
