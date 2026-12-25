#!/bin/sh
set -eu

if [ "$#" -ne 4 ]; then
  echo "usage: download_rc.sh <amd64|arm64> <musl|gnu> <release|latest> <output>" >&2
  exit 2
fi

ARCH="$1"
LIBC="$2"
RELEASE="$3"
OUTPUT="$4"

case "$ARCH" in
  amd64|arm64) ;;
  *) echo "Unsupported rc architecture: '$ARCH' (expected amd64 or arm64; an empty value means the caller's TARGETARCH build argument was not set)" >&2; exit 1 ;;
esac
case "$LIBC" in
  musl) LIBC_SUFFIX="" ;;
  gnu) LIBC_SUFFIX="-gnu" ;;
  *) echo "Unsupported rc libc: '$LIBC'" >&2; exit 1 ;;
esac

validate_tag() {
  case "$1" in
    ""|.|-*|.*|*/*|*..*|*[!0-9A-Za-z._-]*)
      echo "Invalid release tag: '$1'" >&2
      exit 1
      ;;
  esac
}

escape_re2() {
  printf '%s' "$1" | sed 's/[][\\.^$*+?(){}|]/\\&/g'
}

TEMP_DIR=$(mktemp -d)
trap 'rm -rf "$TEMP_DIR"' EXIT HUP INT TERM

REQUESTED_TAG=""
if [ "$RELEASE" = "latest" ]; then
  RELEASE_JSON=$(curl -fsSL https://api.github.com/repos/rustfs/cli/releases/latest)
else
  if [ -z "$RELEASE" ]; then
    echo "Release tag must not be empty" >&2
    exit 1
  fi
  REQUESTED_TAG="$RELEASE"
  validate_tag "$REQUESTED_TAG"
  case "$REQUESTED_TAG" in v*) ;; *) REQUESTED_TAG="v$REQUESTED_TAG" ;; esac
  validate_tag "$REQUESTED_TAG"
  RELEASE_JSON=$(curl -fsSL "https://api.github.com/repos/rustfs/cli/releases/tags/$REQUESTED_TAG")
fi

TAG=$(printf '%s' "$RELEASE_JSON" | jq -er '.tag_name')
validate_tag "$TAG"
if [ -n "$REQUESTED_TAG" ] && [ "$TAG" != "$REQUESTED_TAG" ]; then
  echo "Release API tag '$TAG' does not match requested tag '$REQUESTED_TAG'" >&2
  exit 1
fi
ASSET_NAME="rustfs-cli-linux-${ARCH}${LIBC_SUFFIX}-${TAG}.tar.gz"
ASSET_JSON=$(printf '%s' "$RELEASE_JSON" | jq -cer --arg name "$ASSET_NAME" '.assets[] | select(.name == $name)')
ASSET_URL=$(printf '%s' "$ASSET_JSON" | jq -er '.browser_download_url')
API_DIGEST=$(printf '%s' "$ASSET_JSON" | jq -er '.digest | select(startswith("sha256:")) | sub("^sha256:"; "")')

# v0.1.40 predates the CLI release signing job. Only its exact published archive
# names are accepted, through digests pinned independently of the GitHub API.
EXPECTED_DIGEST=""
case "$TAG" in
  v0.1.40)
    case "$ASSET_NAME" in
      rustfs-cli-linux-amd64-v0.1.40.tar.gz) EXPECTED_DIGEST="3cf9eb5216626f9600a51daecadb068af311adf466efcf95eb115b1bf0c78e85" ;;
      rustfs-cli-linux-amd64-gnu-v0.1.40.tar.gz) EXPECTED_DIGEST="46294b16cca5261ea489e033d7957b78ee22b77454936596a5eaec19909feff0" ;;
      rustfs-cli-linux-arm64-v0.1.40.tar.gz) EXPECTED_DIGEST="9c16527d7a43d0ce57e396041e632cde38cb3b671779e0a39f3e38ed4fc18962" ;;
      rustfs-cli-linux-arm64-gnu-v0.1.40.tar.gz) EXPECTED_DIGEST="5722e32f5b21491edd0e859ad621d6eed80eb00dd68fa1bb67beebdcb9f59137" ;;
      *)
        echo "Release $TAG has no Cosign signature and $ASSET_NAME is not a pinned pre-signing archive" >&2
        exit 1
        ;;
    esac
    ;;
  *)
    COSIGN="${COSIGN_BIN:-}"
    if [ -z "$COSIGN" ]; then
      if command -v cosign >/dev/null 2>&1; then
        COSIGN="cosign"
      else
        HOST_OS=$(uname -s)
        if [ "$HOST_OS" != "Linux" ]; then
          echo "Cannot download cosign automatically on host OS '$HOST_OS'; install cosign or set COSIGN_BIN" >&2
          exit 1
        fi
        HOST_ARCH=$(uname -m)
        case "$HOST_ARCH" in
          x86_64|amd64) HOST_ARCH="amd64" ;;
          aarch64|arm64) HOST_ARCH="arm64" ;;
          *)
            echo "Unsupported host architecture for cosign download: '$HOST_ARCH'" >&2
            exit 1
            ;;
        esac
        case "$HOST_ARCH" in
          amd64)
            COSIGN_SHA256="51c91de4d1a42872db0067b48518175e8cb08f6c1d53c21bdc8cb1c552f53afe"
            COSIGN_ASSET="cosign-linux-amd64"
            ;;
          arm64)
            COSIGN_SHA256="c84ae4e7cf6e53144927a255cc74f160d737d916332d2e78eec681ec33b90977"
            COSIGN_ASSET="cosign-linux-arm64"
            ;;
        esac
        COSIGN="$TEMP_DIR/cosign"
        curl -fsSL "https://github.com/sigstore/cosign/releases/download/v3.1.7/${COSIGN_ASSET}" -o "$COSIGN"
        printf '%s  %s\n' "$COSIGN_SHA256" "$COSIGN" | sha256sum -c - >&2
        chmod 0755 "$COSIGN"
      fi
    fi
    CLI_RELEASE_BASE="https://github.com/rustfs/cli/releases/download/${TAG}"
    curl -fsSL "${CLI_RELEASE_BASE}/SHA256SUMS" -o "$TEMP_DIR/SHA256SUMS"
    curl -fsSL "${CLI_RELEASE_BASE}/SHA256SUMS.sigstore.json" -o "$TEMP_DIR/SHA256SUMS.sigstore.json"
    TAG_PATTERN=$(escape_re2 "$TAG")
    IDENTITY_REGEXP="^https://github\\.com/rustfs/cli/\\.github/workflows/release\\.yml@refs/(tags/${TAG_PATTERN}|heads/main)\$"
    "$COSIGN" verify-blob \
      --bundle "$TEMP_DIR/SHA256SUMS.sigstore.json" \
      --certificate-identity-regexp "$IDENTITY_REGEXP" \
      --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
      "$TEMP_DIR/SHA256SUMS" >&2
    EXPECTED_DIGEST=$(ASSET_NAME="$ASSET_NAME" awk '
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
    ' "$TEMP_DIR/SHA256SUMS") || {
      echo "Signed SHA256SUMS does not list $ASSET_NAME" >&2
      exit 1
    }
    if [ "${#EXPECTED_DIGEST}" -ne 64 ]; then
      echo "Signed SHA256SUMS has an invalid digest for $ASSET_NAME" >&2
      exit 1
    fi
    case "$EXPECTED_DIGEST" in
      *[!0-9a-f]*)
        echo "Signed SHA256SUMS has an invalid digest for $ASSET_NAME" >&2
        exit 1
        ;;
    esac
    ;;
esac

if [ "$API_DIGEST" != "$EXPECTED_DIGEST" ]; then
  echo "Release metadata digest for $ASSET_NAME does not match the verified digest" >&2
  exit 1
fi

curl -fsSL "$ASSET_URL" -o "$TEMP_DIR/rc.tar.gz"
printf '%s  %s\n' "$EXPECTED_DIGEST" "$TEMP_DIR/rc.tar.gz" | sha256sum -c -
tar -tzf "$TEMP_DIR/rc.tar.gz" | grep -Fxq rc || {
  echo "The RustFS CLI archive does not contain rc" >&2
  exit 1
}
tar -xOzf "$TEMP_DIR/rc.tar.gz" rc > "$OUTPUT"
chmod 0755 "$OUTPUT"
