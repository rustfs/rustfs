#!/usr/bin/env bash
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
# Run only on a disposable Ubuntu 24.04 builder, before staging source.
set -euo pipefail
cd /tmp
if (( EUID == 0 )) && [[ ${1:-} != --packages ]]; then
  echo "Use --packages as root, then --toolchain as the build user." >&2
  exit 2
fi
case ${1:---check} in
  --packages|--install)
    if ! grep -qx 'ID=ubuntu' /etc/os-release || ! grep -qx 'VERSION_ID="24.04"' /etc/os-release; then
      echo "Automatic setup requires Ubuntu 24.04." >&2
      exit 1
    fi
    admin=()
    if (( EUID != 0 )); then admin=(sudo -n); fi
    packages=(build-essential pkg-config libssl-dev cmake clang git ca-certificates curl python3)
    if ! command -v rustup >/dev/null; then packages+=(rustup); fi
    "${admin[@]}" apt-get -o Acquire::Retries=2 update
    "${admin[@]}" env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "${packages[@]}"
    ;;
  --check|--toolchain) ;;
  *) echo "Usage: bootstrap.sh [--check | --install | --packages | --toolchain]" >&2; exit 2 ;;
esac
missing=()
for tool in cc c++ make pkg-config cmake clang git curl python3 rustup sha256sum; do
  command -v "$tool" >/dev/null || missing+=("$tool")
done
if (( ${#missing[@]} )); then echo "Missing: ${missing[*]}" >&2; exit 1; fi
pkg-config --exists openssl || { echo "Missing OpenSSL development files" >&2; exit 1; }
if [[ ${1:-} == --packages ]]; then exit 0; fi
toolchain=${RUSTUP_TOOLCHAIN:-stable}
if [[ ${1:-} == --install || ${1:-} == --toolchain ]]; then
  rustup toolchain install "$toolchain" --profile minimal --no-self-update
fi
rustup run "$toolchain" rustc -Vv
rustup run "$toolchain" cargo --version
df -h "$HOME"
