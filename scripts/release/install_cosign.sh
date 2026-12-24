#!/usr/bin/env bash
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
# Install the pinned Cosign Linux binary after verifying its SHA-256.
set -euo pipefail

version="v3.1.7"
sha256="51c91de4d1a42872db0067b48518175e8cb08f6c1d53c21bdc8cb1c552f53afe"
arm64_sha256="c84ae4e7cf6e53144927a255cc74f160d737d916332d2e78eec681ec33b90977"
destination="${1:?usage: $0 <destination> [amd64|arm64]}"
arch="${2:-amd64}"
url="https://github.com/sigstore/cosign/releases/download/${version}/cosign-linux-amd64"
case "${arch}" in
  amd64) ;;
  arm64)
    sha256="${arm64_sha256}"
    url="https://github.com/sigstore/cosign/releases/download/${version}/cosign-linux-arm64"
    ;;
  *)
    echo "Unsupported cosign architecture: ${arch}" >&2
    exit 2
    ;;
esac

tmp="$(mktemp "${TMPDIR:-/tmp}/cosign.XXXXXX")"
trap 'rm -f "${tmp}"' EXIT

curl --fail --location --retry 3 --output "${tmp}" "${url}"
printf '%s  %s\n' "${sha256}" "${tmp}" | sha256sum --check -
mkdir -p "$(dirname "${destination}")"
cp "${tmp}" "${destination}"
chmod 0755 "${destination}"
