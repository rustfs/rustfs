#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Keyless Sigstore signatures and attestations for sealed release outputs."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

import candidate as c

OIDC_ISSUER = "https://token.actions.githubusercontent.com"
PROVENANCE_PREDICATE_TYPE = "https://slsa.dev/provenance/v1"
SBOM_PREDICATE_TYPE = "https://cyclonedx.org/bom"
BUNDLE_SUFFIX = ".sigstore.json"
IMAGE_VARIANTS = ("musl", "gnu")
IMAGE_ATTESTATIONS = ("slsaprovenance1", "cyclonedx")
SIGNATURE_ABSENT = (
    "no signatures found",
    "no matching signatures exist",
)
ATTESTATION_ABSENT = (
    re.compile(r"no matching attestations:\s*$"),
    "none of the attestations matched the predicate type",
)


def workflow_identity(workflow):
    return f"https://github.com/{c.REPOSITORY}/.github/workflows/{workflow}@refs/heads/main"


ASSET_SIGNING_IDENTITY = workflow_identity("release-complete.yml")
IMAGE_SIGNING_IDENTITY = workflow_identity("release-publish.yml")


def release_asset_names(version):
    return ("SHA256SUMS", f"rustfs-{version}.provenance.json", f"rustfs-{version}.sbom.cdx.json")


def _cosign():
    configured = os.environ.get("COSIGN_BIN", "cosign")
    executable = shutil.which(configured)
    c.require(executable is not None, "cosign is required for release signing")
    return executable


def _invoke(args, label, timeout=600):
    try:
        result = subprocess.run([_cosign(), *args], capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ValueError(f"cosign {label} could not complete: {error}") from None
    detail = (result.stderr or result.stdout or "").strip()
    if len(detail) > 1000:
        detail = detail[-1000:]
    return result, detail


def _run(args, label, timeout=600):
    result, detail = _invoke(args, label, timeout=timeout)
    c.require(result.returncode == 0, f"cosign {label} failed: {detail}")
    return result


def _verified(args, label, absent_markers, timeout=600):
    result, detail = _invoke(args, label, timeout=timeout)
    if result.returncode == 0:
        return True
    lowered = detail.lower()
    if any(marker.search(lowered) if isinstance(marker, re.Pattern) else marker in lowered for marker in absent_markers):
        return False
    raise ValueError(f"cosign {label} failed: {detail}")


def _verify_blob(path, bundle):
    _run([
        "verify-blob", "--bundle", str(bundle),
        "--certificate-identity", ASSET_SIGNING_IDENTITY,
        "--certificate-oidc-issuer", OIDC_ISSUER,
        str(path),
    ], f"verify-blob for {path.name}")


def sign_release_assets(directory, version):
    """Sign the finalized release assets and verify every bundle before sealing."""
    directory = Path(directory)
    names = release_asset_names(version)
    for name in names:
        path = directory / name
        c.require(path.is_file() and not path.is_symlink(), f"missing release asset for signing: {name}")
    for name in names:
        path = directory / name
        bundle = directory / f"{name}{BUNDLE_SUFFIX}"
        if bundle.exists() or bundle.is_symlink():
            c.require(bundle.is_file() and not bundle.is_symlink(), f"invalid signature bundle: {bundle.name}")
            _verify_blob(path, bundle)
            continue
        _run(["sign-blob", "--yes", "--bundle", str(bundle), str(path)], f"sign-blob for {name}")
        c.require(bundle.is_file() and not bundle.is_symlink(), f"cosign did not create {bundle.name}")
        _verify_blob(path, bundle)


def verify_release_assets(directory, version):
    """Reject a seal whose release asset signatures are missing or invalid."""
    directory = Path(directory)
    for name in release_asset_names(version):
        path = directory / name
        bundle = directory / f"{name}{BUNDLE_SUFFIX}"
        c.require(path.is_file() and not path.is_symlink(), f"missing signed release asset: {name}")
        c.require(bundle.is_file() and not bundle.is_symlink(), f"missing release asset signature: {bundle.name}")
        _verify_blob(path, bundle)


def _image_references(directory, registries):
    references = []
    for variant in IMAGE_VARIANTS:
        record = c.read_json(Path(directory) / f"image-{variant}.json")
        digest = record.get("digest")
        c.require(isinstance(digest, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", digest),
                  f"image-{variant}.json has an invalid digest")
        for registry in registries:
            references.append((variant, registry, f"{registry}@{digest}"))
    return references


def _verify_signature(reference):
    return _verified([
        "verify",
        "--certificate-identity", IMAGE_SIGNING_IDENTITY,
        "--certificate-oidc-issuer", OIDC_ISSUER,
        "--output", "json",
        reference,
    ], f"verify signature for {reference}", SIGNATURE_ABSENT)


def _verify_attestation(reference, predicate):
    return _verified([
        "verify-attestation",
        "--type", predicate,
        "--certificate-identity", IMAGE_SIGNING_IDENTITY,
        "--certificate-oidc-issuer", OIDC_ISSUER,
        "--output", "json",
        reference,
    ], f"verify {predicate} attestation for {reference}", ATTESTATION_ABSENT)


def ensure_images(inputs, directory, registries, *, allow_create):
    """Sign and attest every promoted image digest, or verify existing bundles only."""
    directory = Path(directory)
    provenance_path = directory / f"rustfs-{inputs['version']}.provenance.json"
    sbom_path = directory / f"rustfs-{inputs['version']}.sbom.cdx.json"
    c.require(provenance_path.is_file() and not provenance_path.is_symlink(), "missing sealed provenance for image attestation")
    c.require(sbom_path.is_file() and not sbom_path.is_symlink(), "missing sealed SBOM for image attestation")
    provenance = c.read_json(provenance_path)
    c.require(provenance.get("_type") == "https://in-toto.io/Statement/v1"
              and provenance.get("predicateType") == PROVENANCE_PREDICATE_TYPE
              and isinstance(provenance.get("predicate"), dict),
              "sealed provenance is not a SLSA v1 statement")
    with tempfile.TemporaryDirectory() as temp:
        predicate_path = Path(temp) / "image-provenance-predicate.json"
        predicate_path.write_text(json.dumps(provenance["predicate"], indent=2, sort_keys=True) + "\n")
        predicates = {"slsaprovenance1": predicate_path, "cyclonedx": sbom_path}
        for variant, registry, reference in _image_references(directory, registries):
            if not _verify_signature(reference):
                c.require(allow_create, f"image-{variant} has no matching signature in {registry}")
                _run(["sign", "--yes", reference], f"sign {reference}")
                c.require(_verify_signature(reference), f"image signature verification failed for {reference}")
            for predicate in IMAGE_ATTESTATIONS:
                if not _verify_attestation(reference, predicate):
                    c.require(allow_create, f"image-{variant} has no matching {predicate} attestation in {registry}")
                    _run([
                        "attest", "--yes", "--type", predicate,
                        "--predicate", str(predicates[predicate]), reference,
                    ], f"attest {predicate} for {reference}")
                    c.require(_verify_attestation(reference, predicate),
                              f"image {predicate} attestation verification failed for {reference}")


def sealed_image_digests(directory):
    digests = {}
    for variant in IMAGE_VARIANTS:
        record = c.read_json(Path(directory) / f"image-{variant}.json")
        digest = record.get("digest")
        c.require(isinstance(digest, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", digest),
                  f"image-{variant}.json has an invalid digest")
        digests[variant] = digest
    return digests


def prepare_attestation_inputs(inputs, directory, output):
    """Write the predicate and per-variant subjects used by GitHub artifact attestations."""
    directory = Path(directory)
    output = Path(output)
    provenance = c.read_json(directory / f"rustfs-{inputs['version']}.provenance.json")
    c.require(provenance.get("_type") == "https://in-toto.io/Statement/v1"
              and provenance.get("predicateType") == PROVENANCE_PREDICATE_TYPE
              and isinstance(provenance.get("predicate"), dict),
              "sealed provenance is not a SLSA v1 statement")
    output.mkdir(parents=True, exist_ok=True)
    (output / "provenance-predicate.json").write_text(json.dumps(provenance["predicate"], indent=2, sort_keys=True) + "\n")
    digests = sealed_image_digests(directory)
    for variant, suffix in (("musl", ""), ("gnu", "-glibc")):
        digest = digests[variant].split(":", 1)[1]
        name = f"docker.io/{c.REPOSITORY}:{inputs['version']}{suffix}"
        (output / f"subject-{variant}.txt").write_text(f"{digest}  {name}\n")
