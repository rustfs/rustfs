#!/usr/bin/env bash
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
# Install the pinned Cosign Linux binary after verifying its SHA-256.
set -euo pipefail

version="v3.1.7"
sha256="51c91de4d1a42872db0067b48518175e8cb08f6c1d53c21bdc8cb1c552f53afe"
destination="${1:?usage: $0 <destination>}"

tmp="$(mktemp "${TMPDIR:-/tmp}/cosign.XXXXXX")"
trap 'rm -f "${tmp}"' EXIT

curl --fail --location --retry 3 --output "${tmp}" \
  "https://github.com/sigstore/cosign/releases/download/${version}/cosign-linux-amd64"
printf '%s  %s\n' "${sha256}" "${tmp}" | sha256sum --check -
install -m 755 "${tmp}" "${destination}"
