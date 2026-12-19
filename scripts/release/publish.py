#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Promote an approved seal. This module never compiles or packages a deliverable."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

import candidate as c
import pipeline
import signing

REGISTRIES = ("docker.io/rustfs/rustfs", "ghcr.io/rustfs/rustfs", "quay.io/rustfs/rustfs")
HELM_OCI_REPOSITORY = "oci://ghcr.io/rustfs/charts"
ATTESTATION_INPUTS = Path("attestation")


def api(path, method="GET", body=None, missing=False):
    args = ["gh", "api", "--method", method, path]
    if body is not None:
        args += ["--input", "-"]
    result = subprocess.run(args, input=json.dumps(body) if body is not None else None, text=True,
                            capture_output=True, timeout=120)
    if result.returncode:
        if missing and "(HTTP 404)" in result.stderr:
            return None
        raise ValueError(f"GitHub {method} failed for {path}: {result.stderr.strip()}")
    return json.loads(result.stdout) if result.stdout.strip() else None


def verify_loaded(run_id, expected, directory, current, complete, *, emit=True):
    directory = Path(directory)
    manifest_path = directory / "release-manifest.json"
    c.require(c.HEX64.fullmatch(expected or "") and c.file_digest(manifest_path) == expected, "publication approval does not match the sealed manifest")
    seal = c.read_json(manifest_path)
    pipeline.verify_seal_files(seal, directory)
    c.require(seal["stage"] == "complete" and seal.get("complete_run_id") == complete["id"], "seal belongs to another completion run")
    inputs = c.validate_inputs(c.read_json(directory / "inputs.json"))
    c.require(seal.get("inputs_sha256") == c.digest(inputs), "seal inputs changed")
    c.require(seal.get("aliases") == pipeline.aliases(inputs), "release aliases differ from the approved versioned archives")
    pipeline.check_recipe(inputs)
    origin = pipeline.get_run(inputs["origin_run_id"], "release-candidate.yml")
    c.require(origin["head_sha"] == inputs["workflow_sha"], "candidate producer changed")
    candidate, summary = pipeline.certify(inputs, directory, {origin["id"]: origin, complete["id"]: complete}, "full")
    c.require(candidate == seal.get("candidate") and summary == seal.get("summary") and summary["publish_allowed"], "full certification does not match the seal")
    pipeline.verify_deliveries(inputs, directory)
    pipeline.check_acceptance(seal["acceptance"]["report"])
    c.require(c.HEX64.fullmatch(seal["acceptance"].get("linux_manifest_sha256", "")), "missing Linux acceptance digest")
    if emit:
        c.emit_output("version", inputs["version"])
        c.emit_output("source_sha", inputs["source_sha"])
    return inputs, seal, current


def verify(run_id, expected, directory):
    current = pipeline.current_run("release-publish.yml")
    complete = pipeline.get_run(run_id, "release-complete.yml")
    c.download_artifact(complete, "release-seal", directory)
    return verify_loaded(run_id, expected, directory, current, complete)


def ensure_tag(inputs, manifest_sha):
    version, source = inputs["version"], inputs["source_sha"]
    message = f"RustFS {version}\nRelease manifest SHA-256: {manifest_sha}\n"
    path = f"repos/{c.REPOSITORY}/git/ref/tags/{version}"
    reference = api(path, missing=True)
    if reference is None:
        tag = api(f"repos/{c.REPOSITORY}/git/tags", "POST", {"tag": version, "message": message, "object": source, "type": "commit"})
        api(f"repos/{c.REPOSITORY}/git/refs", "POST", {"ref": f"refs/tags/{version}", "sha": tag["sha"]})
        reference = api(path)
    c.require(reference["object"]["type"] == "tag", "existing release tag is not an annotated candidate tag")
    tag = api(f"repos/{c.REPOSITORY}/git/tags/{reference['object']['sha']}")
    c.require(tag.get("tag") == version and tag.get("object", {}).get("sha") == source and tag.get("object", {}).get("type") == "commit"
              and tag.get("message", "").rstrip() == message.rstrip(), "public tag already identifies different source or bytes; never move it")


def public_files(directory):
    names = {"release-manifest.json", "SHA256SUMS", "SHA512SUMS", "release-evidence.zip"}
    return sorted(p for p in directory.iterdir() if p.name in names or p.suffix in (".zip", ".deb", ".rpm", ".tgz")
                  or p.name.endswith((".sbom.cdx.json", ".provenance.json", ".sigstore.json")))


def verification_notes(inputs, directory=None):
    version = inputs["version"]
    if directory is not None:
        digests = signing.sealed_image_digests(directory)
        published = (
            "Published image index digests (identical on Docker Hub, GHCR and Quay):\n\n"
            f"- `rustfs/rustfs:{version}`: `{digests['musl']}`\n"
            f"- `rustfs/rustfs:{version}-glibc`: `{digests['gnu']}`\n"
        )
        digest_vars = f'MUSL_DIGEST="{digests["musl"]}"\nGLIBC_DIGEST="{digests["gnu"]}"\n'
    else:
        published = "Image index digests are recorded in `image-musl.json` and `image-gnu.json` inside `release-evidence.zip`.\n"
        digest_vars = 'MUSL_DIGEST="sha256:<musl-index-digest>"\nGLIBC_DIGEST="sha256:<glibc-index-digest>"\n'
    return (
        "## Verifying this release\n\n"
        f"{published}\n"
        "Signatures and attestations use keyless Sigstore signing with GitHub Actions OIDC. Verify the exact image digest before deploying:\n\n"
        "```bash\n"
        f"{digest_vars}"
        '# Use GLIBC_DIGEST instead of MUSL_DIGEST for the glibc image.\n'
        'IMAGE="docker.io/rustfs/rustfs@${MUSL_DIGEST}"\n'
        'IMAGE_IDENTITY="https://github.com/rustfs/rustfs/.github/workflows/release-publish.yml@refs/heads/main"\n'
        'cosign verify --certificate-identity "$IMAGE_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com "$IMAGE"\n'
        'cosign verify-attestation --type slsaprovenance1 --certificate-identity "$IMAGE_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com "$IMAGE"\n'
        'cosign verify-attestation --type cyclonedx --certificate-identity "$IMAGE_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com "$IMAGE"\n'
        'gh attestation verify "oci://$IMAGE" --repo rustfs/rustfs --cert-identity "$IMAGE_IDENTITY"\n'
        'gh attestation verify "oci://$IMAGE" --repo rustfs/rustfs --cert-identity "$IMAGE_IDENTITY" --predicate-type https://cyclonedx.org/bom\n'
        "```\n\n"
        "Verify the signed `SHA256SUMS`, provenance and SBOM release assets with the identity of the sealing workflow:\n\n"
        "```bash\n"
        'ASSET_IDENTITY="https://github.com/rustfs/rustfs/.github/workflows/release-complete.yml@refs/heads/main"\n'
        'cosign verify-blob --bundle SHA256SUMS.sigstore.json --certificate-identity "$ASSET_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS\n'
        f'cosign verify-blob --bundle rustfs-{version}.provenance.json.sigstore.json --certificate-identity "$ASSET_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com rustfs-{version}.provenance.json\n'
        f'cosign verify-blob --bundle rustfs-{version}.sbom.cdx.json.sigstore.json --certificate-identity "$ASSET_IDENTITY" --certificate-oidc-issuer https://token.actions.githubusercontent.com rustfs-{version}.sbom.cdx.json\n'
        "sha256sum --check SHA256SUMS\n"
        "```\n\n"
        "See `docs/operations/release-pipeline.md` in the repository for the complete verification commands for images, provenance, SBOM and release assets."
    )


def find_release(inputs, endpoint):
    value = api(endpoint + "/tags/" + inputs["version"], missing=True)
    if value is not None:
        return value
    matches = []
    for page in range(1, 101):
        batch = api(f"{endpoint}?per_page=100&page={page}")
        c.require(isinstance(batch, list), "unexpected GitHub releases response")
        matches.extend(item for item in batch if isinstance(item, dict) and item.get("tag_name") == inputs["version"])
        if len(batch) < 100:
            break
    c.require(len(matches) <= 1, "multiple GitHub releases use the approved tag; refusing to choose one")
    return matches[0] if matches else None


def release(inputs, manifest_sha, directory=None):
    endpoint = f"repos/{c.REPOSITORY}/releases"
    value = find_release(inputs, endpoint)
    marker = f"Release manifest SHA-256: {manifest_sha}"
    if value is None:
        notes = api(endpoint + "/generate-notes", "POST", {"tag_name": inputs["version"], "target_commitish": inputs["source_sha"],
                                                          "previous_tag_name": inputs["previous"]["version"]})
        body = marker + "\n\n" + notes["body"] + "\n\n" + verification_notes(inputs, directory)
        value = api(endpoint, "POST", {"tag_name": inputs["version"], "target_commitish": inputs["source_sha"],
                                      "name": f"RustFS {inputs['version']}", "body": body,
                                      "draft": True, "prerelease": "-" in inputs["version"], "make_latest": "false"})
    c.require(marker in value.get("body", ""), "existing release belongs to another sealed candidate")
    return value


def github_assets(inputs, value, paths):
    assets = []
    for page in range(1, 101):
        batch = api(f"repos/{c.REPOSITORY}/releases/{value['id']}/assets?per_page=100&page={page}")
        assets.extend(batch)
        if len(batch) < 100:
            break
    known = {a["name"]: a for a in assets}
    c.require(len(known) == len(assets) and set(known) <= {p.name for p in paths}, "release has unsealed or duplicate assets")
    for path in paths:
        old = known.get(path.name)
        if old is None:
            # No --clobber: a race or interrupted upload must fail closed.
            subprocess.run(["gh", "release", "upload", inputs["version"], str(path), "--repo", c.REPOSITORY], check=True, timeout=600)
        else:
            c.require(old.get("digest") == "sha256:" + c.file_digest(path) and old.get("size") == path.stat().st_size,
                      "existing release asset differs; never overwrite accepted bytes")
    actual = api(f"repos/{c.REPOSITORY}/releases/{value['id']}/assets?per_page=100")
    c.require(len(actual) == len(paths), "release asset set incomplete")
    for path in paths:
        match = [a for a in actual if a["name"] == path.name]
        c.require(len(match) == 1 and match[0].get("digest") == "sha256:" + c.file_digest(path)
                  and match[0].get("size") == path.stat().st_size, "uploaded release asset verification failed")


def aws(*args, capture=True):
    return subprocess.run(["aws", "--endpoint-url", os.environ["R2_ENDPOINT"], *args],
                          text=True, capture_output=capture, check=False, timeout=600)


def r2_file(path, key, *, mutable=False):
    bucket = os.environ["R2_BUCKET"]
    expected = c.file_digest(path)
    head = aws("s3api", "head-object", "--bucket", bucket, "--key", key)
    if head.returncode and "(404)" not in head.stderr:
        raise ValueError("R2 lookup failed; refusing to treat an unavailable destination as empty")
    if head.returncode == 0:
        with tempfile.TemporaryDirectory() as temp:
            old = Path(temp) / "object"
            result = aws("s3", "cp", f"s3://{bucket}/{key}", str(old), "--only-show-errors")
            c.require(result.returncode == 0, "could not verify existing R2 object")
            if c.file_digest(old) == expected:
                return
            c.require(mutable, "existing versioned R2 object differs; never overwrite it")
    args = ["s3api", "put-object", "--bucket", bucket, "--key", key, "--body", str(path), "--metadata", json.dumps({"sha256": expected})]
    if not mutable:
        args += ["--if-none-match", "*"]
    result = aws(*args)
    c.require(result.returncode == 0, "R2 upload failed; retry the same seal after checking destination state")
    with tempfile.TemporaryDirectory() as temp:
        actual = Path(temp) / "object"
        result = aws("s3", "cp", f"s3://{bucket}/{key}", str(actual), "--only-show-errors")
        c.require(result.returncode == 0 and c.file_digest(actual) == expected, "R2 read-back digest mismatch")


def image_digest(reference, *, missing=False):
    result = subprocess.run(["skopeo", "inspect", "--authfile", os.environ["REGISTRY_AUTH_FILE"], "--raw", f"docker://{reference}"],
                            capture_output=True, timeout=120)
    if result.returncode:
        error = result.stderr.decode(errors="replace").lower()
        if missing and ("manifest unknown" in error or "manifest_unknown" in error or "name unknown" in error):
            return None
        raise ValueError(f"cannot verify registry manifest for {reference}")
    return "sha256:" + hashlib.sha256(result.stdout).hexdigest()


def copy_image(archive, reference, expected, *, mutable=False):
    old = image_digest(reference, missing=True)
    if old == expected:
        return
    c.require(old is None or mutable, "existing image tag identifies different bytes; never replace it")
    subprocess.run(["skopeo", "copy", "--authfile", os.environ["REGISTRY_AUTH_FILE"], "--all", "--preserve-digests",
                    f"oci-archive:{archive}", f"docker://{reference}"], check=True, timeout=1800)
    c.require(image_digest(reference) == expected, "registry changed the accepted image digest")


def images(inputs, directory, *, latest=False):
    for variant, suffix in (("musl", ""), ("gnu", "-glibc")):
        record = c.read_json(directory / f"image-{variant}.json")
        for registry in REGISTRIES:
            tag = ("latest" if latest else inputs["version"]) + suffix
            copy_image(directory / f"image-{variant}.tar", f"{registry}:{tag}", record["digest"], mutable=latest)


GITHUB_ATTESTATION_ABSENT = (
    re.compile(r"(?:^|\n)error:\s*no attestations found\s*$"),
    "no attestations found for subject",
    "no attestations found with predicate type",
    f"http 404: not found (https://api.github.com/repos/{c.REPOSITORY}/attestations/".lower(),
)


def github_attestation_present(digest, predicate_type):
    args = [
        "gh", "attestation", "verify", f"oci://{REGISTRIES[0]}@{digest}",
        "--repo", c.REPOSITORY,
        "--cert-identity", signing.IMAGE_SIGNING_IDENTITY,
        "--cert-oidc-issuer", signing.OIDC_ISSUER,
        "--predicate-type", predicate_type,
    ]
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=180)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ValueError(f"gh attestation verify could not complete for image digest {digest}: {error}") from None
    if result.returncode == 0:
        return True
    detail = "\n".join(part for part in (result.stderr, result.stdout) if part).strip()
    if len(detail) > 1000:
        detail = detail[-1000:]
    lowered = detail.lower()
    if any(marker.search(lowered) if isinstance(marker, re.Pattern) else marker in lowered
           for marker in GITHUB_ATTESTATION_ABSENT):
        return False
    raise ValueError(f"GitHub attestation verification failed for image digest {digest}: {detail}")


def emit_github_attestation_outputs(inputs, directory, output):
    signing.prepare_attestation_inputs(inputs, directory, output)
    digests = signing.sealed_image_digests(directory)
    outputs = []
    for label, predicate in (("provenance", signing.PROVENANCE_PREDICATE_TYPE), ("sbom", signing.SBOM_PREDICATE_TYPE)):
        for variant in signing.IMAGE_VARIANTS:
            outputs.append((f"{label}_{variant}_needed",
                            "false" if github_attestation_present(digests[variant], predicate) else "true"))
    for name, value in outputs:
        c.emit_output(name, value)


def verify_github_attestations(inputs, directory):
    digests = signing.sealed_image_digests(directory)
    for label, predicate in (("SLSA provenance", signing.PROVENANCE_PREDICATE_TYPE), ("CycloneDX SBOM", signing.SBOM_PREDICATE_TYPE)):
        for variant in signing.IMAGE_VARIANTS:
            c.require(github_attestation_present(digests[variant], predicate),
                      f"missing GitHub {label} attestation for image-{variant} digest")


def publish_version(inputs, seal, directory, manifest_sha, *, sign_images=True,
                    require_github_attestations=False, undraft=True):
    directory = Path(directory)
    signing.verify_release_assets(directory, inputs["version"])
    ensure_tag(inputs, manifest_sha)
    value = release(inputs, manifest_sha, directory)
    paths = public_files(directory)
    with tempfile.TemporaryDirectory() as temp:
        alias_paths = []
        for name, source in seal["aliases"].items():
            path = Path(temp) / name
            shutil.copyfile(directory / source, path)
            alias_paths.append(path)
        github_assets(inputs, value, paths + alias_paths)
    for path in paths:
        prefix = "artifacts/rustfs/release/"
        if path.name in ("release-manifest.json", "release-evidence.zip", "SHA256SUMS", "SHA512SUMS", "SHA256SUMS.sigstore.json"):
            prefix += inputs["version"] + "/"
        r2_file(path, prefix + path.name)
    images(inputs, directory)
    signing.ensure_images(inputs, directory, REGISTRIES, allow_create=sign_images)
    if require_github_attestations:
        verify_github_attestations(inputs, directory)
    # Every versioned destination is verified before the draft is made public.
    if undraft and value["draft"]:
        api(f"repos/{c.REPOSITORY}/releases/{value['id']}", "PATCH",
            {"draft": False, "prerelease": "-" in inputs["version"], "make_latest": "false"})


def finalize(inputs, seal, directory, manifest_sha):
    publish_version(inputs, seal, directory, manifest_sha, sign_images=False,
                    require_github_attestations=True, undraft=True)


def stable_key(version):
    c.require(isinstance(version, str) and re.fullmatch(r"v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", version), "invalid stable channel version")
    return tuple(map(int, version.lstrip("v").split(".")))


def helm_oci_digest(version, package_name, *, missing=False):
    reference = f"{HELM_OCI_REPOSITORY}/rustfs"
    env = dict(os.environ, HELM_REGISTRY_CONFIG=os.environ["REGISTRY_AUTH_FILE"])
    with tempfile.TemporaryDirectory() as temp:
        result = subprocess.run(
            ["helm", "pull", reference, "--version", version, "--destination", temp],
            env=env, capture_output=True, timeout=120,
        )
        if result.returncode:
            error = result.stderr.decode(errors="replace").lower()
            if missing and ("not found" in error or "manifest unknown" in error or "manifest_unknown" in error or "name unknown" in error or "404" in error):
                return None
            raise ValueError(f"cannot verify Helm OCI chart {reference}:{version}: {result.stderr.decode(errors='replace').strip()}")
        pulled = Path(temp) / package_name
        c.require(pulled.is_file(), f"pulled Helm OCI chart missing expected archive {package_name}")
        return c.file_digest(pulled)


def helm_oci(inputs, package, expected):
    version = inputs["version"]
    old = helm_oci_digest(version, package.name, missing=True)
    if old == expected:
        return
    c.require(old is None, "published Helm OCI chart already has different bytes; never replace it")
    env = dict(os.environ, HELM_REGISTRY_CONFIG=os.environ["REGISTRY_AUTH_FILE"])
    subprocess.run(["helm", "push", str(package), HELM_OCI_REPOSITORY], env=env, check=True, timeout=120)
    c.require(helm_oci_digest(version, package.name) == expected, "Helm OCI registry read-back digest mismatch")


def helm(inputs, directory):
    record = c.read_json(directory / "chart.json")
    package = directory / record["name"]
    c.require(c.file_digest(package) == record["sha256"], "Helm package changed")
    env = dict(os.environ, GH_TOKEN=os.environ["HELM_TOKEN"])
    subprocess.run(["gh", "auth", "setup-git", "--hostname", "github.com"], env=env, check=True, timeout=60)
    with tempfile.TemporaryDirectory() as temp:
        subprocess.run(["git", "clone", "--depth", "1", "--branch", "main", "https://github.com/rustfs/helm.git", temp], env=env, check=True, timeout=120)
        path = Path(temp) / package.name
        if path.exists():
            c.require(c.file_digest(path) == record["sha256"], "published Helm version already has different bytes")
            c.require((Path(temp) / "index.yaml").is_file(), "existing Helm chart has no index")
        else:
            shutil.copyfile(package, path)
            c.command(["helm", "repo", "index", ".", "--url", "https://charts.rustfs.com"], cwd=temp)
            c.command(["git", "config", "user.name", "RustFS Release"], cwd=temp)
            c.command(["git", "config", "user.email", "dev@rustfs.com"], cwd=temp)
            c.command(["git", "add", package.name, "index.yaml"], cwd=temp)
            c.command(["git", "commit", "-m", f"chore: publish chart {inputs['version']}"], cwd=temp)
            subprocess.run(["git", "push", "origin", "HEAD:main"], cwd=temp, env=env, check=True, timeout=120)
    helm_oci(inputs, package, record["sha256"])


def channels(inputs, seal, directory, manifest_sha):
    # Recheck all immutable destinations, including when resuming a failed job.
    publish_version(inputs, seal, directory, manifest_sha, sign_images=False,
                    require_github_attestations=True, undraft=False)
    # The versioned Helm catalog entry must still be completed when a newer
    # release already owns the mutable channels.
    helm(inputs, directory)
    if "-" in inputs["version"]:
        return
    latest = api(f"repos/{c.REPOSITORY}/releases/latest", missing=True)
    if latest and stable_key(latest["tag_name"]) > stable_key(inputs["version"]):
        print("A newer stable release owns the channels; keeping its pointers.")
        return
    value = release(inputs, manifest_sha, directory)
    # GitHub Latest also acts as a monotonic marker during partial channel
    # failures. Versioned assets and images are already fully available here.
    api(f"repos/{c.REPOSITORY}/releases/{value['id']}", "PATCH", {"make_latest": "true"})
    images(inputs, directory, latest=True)
    for target in c.TARGETS:
        path = directory / f"rustfs-{target}-v{inputs['version']}.zip"
        r2_file(path, f"artifacts/rustfs/release/rustfs-{target}-latest.zip", mutable=True)
    pointer = {"version": inputs["version"], "tag": inputs["version"], "release_date": value.get("published_at"),
               "release_type": "stable", "download_url": f"https://github.com/{c.REPOSITORY}/releases/tag/{inputs['version']}"}
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "latest.json"
        c.write_json(path, pointer)
        subprocess.run([os.environ["OSSUTIL_BIN"], "cp", str(path), "oss://rustfs-version/latest.json", "--force"], check=True, timeout=120)
        actual = Path(temp) / "actual.json"
        subprocess.run([os.environ["OSSUTIL_BIN"], "cp", "oss://rustfs-version/latest.json", str(actual)], check=True, timeout=120)
        c.require(c.read_json(actual) == pointer, "installer pointer did not match the published release")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=("verify", "version", "finalize", "channels"))
    p.add_argument("--run-id", type=int, required=True)
    p.add_argument("--digest", required=True)
    p.add_argument("--directory", type=Path, required=True)
    args = p.parse_args()
    if args.mode == "verify":
        verify(args.run_id, args.digest, args.directory)
        return
    if args.mode == "finalize":
        current = pipeline.current_run("release-publish.yml")
        complete = pipeline.get_run(args.run_id, "release-complete.yml")
        inputs, seal, current = verify_loaded(args.run_id, args.digest, args.directory, current, complete, emit=False)
    else:
        inputs, seal, current = verify(args.run_id, args.digest, args.directory)
    for name in ("R2_ENDPOINT", "R2_BUCKET", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "REGISTRY_AUTH_FILE"):
        c.require(bool(os.environ.get(name)), f"missing publication setting: {name}")
    if args.mode == "version":
        publish_version(inputs, seal, args.directory, args.digest, sign_images=True,
                        require_github_attestations=False, undraft=False)
        emit_github_attestation_outputs(inputs, args.directory, ATTESTATION_INPUTS)
        return
    if args.mode == "finalize":
        finalize(inputs, seal, args.directory, args.digest)
        stage = "version"
    else:
        c.require(os.environ.get("HELM_TOKEN") and os.environ.get("OSSUTIL_BIN"), "missing channel publication settings")
        channels(inputs, seal, args.directory, args.digest)
        stage = "channels"
    c.write_json("publication.json", {"schema": 1, "version": inputs["version"], "manifest_sha256": args.digest,
                                     "source_sha": inputs["source_sha"], "complete_run_id": args.run_id,
                                     "publish_run_id": current["id"], "stage": stage})


if __name__ == "__main__":
    main()
