#!/usr/bin/env bash
# Reproducible arbitre validation for rustfs workflows.
# Run from anywhere; it cd's to the repository root (parent of this directory).
# It never modifies tracked files: the arbitre binary and baseline are kept in
# a temporary directory that is removed on exit.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"
CFG="$HERE/config/arbitre.yaml"
VERSION="3.1.0"
VERSION_SHA="e96132ce6c8d7f0053b56b652f86d8b5ae3e8ef5"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
AB="$TMP/arbitre"

cd "$REPO" || exit 1

# Resolve the arbitre binary: prefer an installed one, else download the pinned
# release into the temp dir. The release archive is not verified by the publisher.
if command -v arbitre >/dev/null 2>&1; then
  AB="$(command -v arbitre)"
elif [[ -x "$HERE/tools/arbitre" ]]; then
  AB="$HERE/tools/arbitre"
else
  os="$(uname -s)"
  arch="$(uname -m)"
  case "${os}-${arch}" in
    Darwin-arm64) asset="arbitre_${VERSION}_darwin_arm64.tar.gz" ;;
    Darwin-x86_64) asset="arbitre_${VERSION}_darwin_amd64.tar.gz" ;;
    Linux-x86_64) asset="arbitre_${VERSION}_linux_amd64.tar.gz" ;;
    Linux-aarch64) asset="arbitre_${VERSION}_linux_arm64.tar.gz" ;;
    *) echo "Unsupported platform ${os}-${arch}; install arbitre ${VERSION} manually." >&2; exit 1 ;;
  esac
  echo "Downloading arbitre ${VERSION} (${VERSION_SHA}) ..."
  curl -fsSL "https://github.com/jdx/arbitre/releases/download/v${VERSION}/${asset}" -o "$TMP/arbitre.tgz" || exit 1
  tar -xzf "$TMP/arbitre.tgz" -C "$TMP" arbitre || exit 1
fi

echo "== arbitre version =="
"$AB" --version
echo

echo "== 1. actionlint baseline (repo gate) =="
actionlint
echo "actionlint exit: $?"
echo

echo "== 2. arbitre correctness (actionlint-equivalent) =="
"$AB" --profile correctness --format summary --no-color
echo "correctness exit: $?"
echo

echo "== 3. arbitre default (security + policy) =="
"$AB" --format summary --no-color
echo "default exit: $?"
echo

echo "== 4. candidate config (correctness + warn-level security) =="
"$AB" -c "$CFG" --format summary --no-color
echo "candidate exit: $?"
echo

echo "== 5. candidate config with baseline (debt hidden, new findings shown) =="
"$AB" -c "$CFG" --baseline-write="$TMP/baseline.json" >/dev/null 2>&1
"$AB" -c "$CFG" --baseline="$TMP/baseline.json" --format summary --no-color
echo "candidate+baseline exit: $?"
echo

echo "== 6. fixable findings in default profile =="
"$AB" --format json --no-color 2>/dev/null | python3 -c '
import json, sys, collections
d = json.load(sys.stdin)
fx = [x for x in d if x.get("fix")]
print("auto-fixable:", len(fx), dict(collections.Counter(x["id"] for x in fx)))
'
echo

echo "== 7. tracked-file cleanliness =="
git status --short
