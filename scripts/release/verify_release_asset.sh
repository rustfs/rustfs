#!/bin/sh
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
# Print the trusted SHA-256 for a RustFS release asset.
#
# Signed releases carry SHA256SUMS.sigstore.json produced by the sealing
# workflow. Releases published before that pipeline (currently 1.1.0) have no
# signature; only the exact ZIP names from that release are accepted through
# the pinned digests below. Any other tag without a valid bundle fails closed.
set -eu

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <release-tag> <asset-name>" >&2
  exit 2
fi

tag="$1"
asset="$2"

case "${tag}" in
  ""|.|-*|.*|*/*|*..*|*[!0-9A-Za-z._-]*)
    echo "Invalid release tag: ${tag}" >&2
    exit 2
    ;;
esac

case "${tag}" in
  1.1.0|v1.1.0)
    case "${asset}" in
      rustfs-linux-x86_64-musl-v1.1.0.zip|rustfs-linux-x86_64-musl-latest.zip)
        digest="13774255d281bd54e0b8d44c63dc9e6923b64fe347eedfd23a2177733a108018"
        ;;
      rustfs-linux-aarch64-musl-v1.1.0.zip|rustfs-linux-aarch64-musl-latest.zip)
        digest="5677ac0ffcfbdf25a43242194afbe9d0f5f36a3f9d834deb75f3571b60cde1c5"
        ;;
      rustfs-linux-x86_64-gnu-v1.1.0.zip|rustfs-linux-x86_64-gnu-latest.zip)
        digest="09ff3c593fea638645f071605716335203fc10c4fa6ee7b3855dc3be14819068"
        ;;
      rustfs-linux-aarch64-gnu-v1.1.0.zip|rustfs-linux-aarch64-gnu-latest.zip)
        digest="67833de34dfd5c33f88e852c57fc50749e553b6c4efb4d2f324f7ed44592eb5e"
        ;;
      *)
        echo "Release ${tag} has no Cosign signature and ${asset} is not a pinned pre-signing artifact" >&2
        exit 1
        ;;
    esac
    printf '%s\n' "${digest}"
    exit 0
    ;;
esac

version="${tag#v}"
case "${asset}" in
  rustfs-linux-x86_64-musl-v"${version}".zip|rustfs-linux-aarch64-musl-v"${version}".zip|rustfs-linux-x86_64-gnu-v"${version}".zip|rustfs-linux-aarch64-gnu-v"${version}".zip)
    ;;
  *)
    echo "Signed release asset ${asset} does not match release ${tag}" >&2
    exit 1
    ;;
esac

cosign_bin="${COSIGN_BIN:-cosign}"
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT HUP INT TERM
release_base="https://github.com/rustfs/rustfs/releases/download/${tag}"

curl -fsSL "${release_base}/SHA256SUMS" -o "${work}/SHA256SUMS"
curl -fsSL "${release_base}/SHA256SUMS.sigstore.json" -o "${work}/SHA256SUMS.sigstore.json"
"${cosign_bin}" verify-blob \
  --bundle "${work}/SHA256SUMS.sigstore.json" \
  --certificate-identity "https://github.com/rustfs/rustfs/.github/workflows/release-complete.yml@refs/heads/main" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
  "${work}/SHA256SUMS" >&2

digest="$(ASSET_NAME="${asset}" awk '
  NF >= 2 {
    name = $2
    sub(/^\*/, "", name)
    if (name == ENVIRON["ASSET_NAME"]) {
      print $1
      found = 1
    }
  }
  END {
    if (!found) exit 1
  }
' "${work}/SHA256SUMS")" || {
  echo "Signed SHA256SUMS does not list ${asset}" >&2
  exit 1
}

if [ "${#digest}" -ne 64 ]; then
  echo "Signed SHA256SUMS has an invalid digest for ${asset}" >&2
  exit 1
fi
case "${digest}" in
  *[!0-9a-f]*)
    echo "Signed SHA256SUMS has an invalid digest for ${asset}" >&2
    exit 1
    ;;
esac

printf '%s\n' "${digest}"
