# Copyright 2024 RustFS Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

ARG BINARY_SOURCE=download

FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS download

ARG TARGETARCH
ARG RELEASE=latest
ARG RC_RELEASE=latest

COPY scripts/release/install_cosign.sh /usr/local/bin/install_cosign.sh
COPY scripts/release/verify_release_asset.sh /usr/local/bin/verify_release_asset.sh

RUN apk add --no-cache bash ca-certificates curl jq unzip
RUN bash /usr/local/bin/install_cosign.sh /usr/local/bin/cosign "$TARGETARCH"
WORKDIR /build

RUN set -eux; \
    case "$TARGETARCH" in \
      amd64)  ARCH_SUBSTR="x86_64-musl"  ;; \
      arm64)  ARCH_SUBSTR="aarch64-musl" ;; \
      *) echo "Unsupported TARGETARCH=$TARGETARCH" >&2; exit 1 ;; \
    esac; \
    if [ "$RELEASE" = "latest" ]; then \
      RELEASE_JSON="$(curl -fsSL https://api.github.com/repos/rustfs/rustfs/releases | jq -c '.[0]')"; \
      TAG="$(printf '%s' "$RELEASE_JSON" | jq -r '.tag_name // empty')"; \
    else \
      TAG="$RELEASE"; \
      RELEASE_JSON="$(curl -fsSL "https://api.github.com/repos/rustfs/rustfs/releases/tags/$TAG" 2>/dev/null || true)"; \
      if [ -z "$RELEASE_JSON" ]; then \
        if [ "${TAG#v}" = "$TAG" ]; then \
          ALT_TAG="v$TAG"; \
        else \
          ALT_TAG="${TAG#v}"; \
        fi; \
        echo "Primary tag lookup failed, retrying with alternate tag: $ALT_TAG"; \
        RELEASE_JSON="$(curl -fsSL "https://api.github.com/repos/rustfs/rustfs/releases/tags/$ALT_TAG")"; \
        TAG="$ALT_TAG"; \
      fi; \
    fi; \
    if [ -z "$TAG" ] || [ -z "$RELEASE_JSON" ]; then echo "Failed to resolve release metadata" >&2; exit 1; fi; \
    case "$TAG" in ""|.|-*|.*|*/*|*..*|*[!0-9A-Za-z._-]*) echo "Invalid release tag: $TAG" >&2; exit 1 ;; esac; \
    echo "Using tag: $TAG (arch pattern: $ARCH_SUBSTR)"; \
    ASSET_NAME="rustfs-linux-${ARCH_SUBSTR}-v${TAG#v}.zip"; \
    ASSET_JSON="$(printf '%s' "$RELEASE_JSON" | jq -c --arg name "$ASSET_NAME" '.assets[] | select(.name == $name) | {name: .name, url: .browser_download_url, digest: .digest}' | head -n 1)"; \
    if [ -z "$ASSET_JSON" ]; then echo "Failed to locate release asset $ASSET_NAME for $ARCH_SUBSTR at tag $TAG" >&2; exit 1; fi; \
    ASSET_NAME="$(printf '%s' "$ASSET_JSON" | jq -r '.name // empty')"; \
    URL="$(printf '%s' "$ASSET_JSON" | jq -r '.url // empty')"; \
    DIGEST="$(printf '%s' "$ASSET_JSON" | jq -r '.digest // empty')"; \
    SHA256="$(printf '%s' "$DIGEST" | sed 's/^sha256://')"; \
    if [ -z "$URL" ] || [ -z "$ASSET_NAME" ]; then echo "Failed to locate release asset for $ARCH_SUBSTR at tag $TAG" >&2; exit 1; fi; \
    EXPECTED_SHA256="$(sh /usr/local/bin/verify_release_asset.sh "$TAG" "$ASSET_NAME")"; \
    if [ -z "$EXPECTED_SHA256" ]; then echo "Failed to verify release digest for $ASSET_NAME" >&2; exit 1; fi; \
    if [ -n "$SHA256" ] && [ "$SHA256" != "$EXPECTED_SHA256" ]; then echo "Release metadata digest for $ASSET_NAME does not match the verified digest" >&2; exit 1; fi; \
    SHA256="$EXPECTED_SHA256"; \
    echo "Downloading: $URL"; \
    curl -fL "$URL" -o rustfs.zip; \
    printf '%s  rustfs.zip\n' "$SHA256" | sha256sum -c -; \
    unzip -q rustfs.zip -d /build; \
    # If binary is not in root directory, try to locate and move from zip to /build/rustfs
    if [ ! -x /build/rustfs ]; then \
      BIN_PATH="$(unzip -Z -1 rustfs.zip | grep -E '(^|/)rustfs$' | head -n 1 || true)"; \
      if [ -n "$BIN_PATH" ]; then \
        mkdir -p /build/.tmp && unzip -q rustfs.zip "$BIN_PATH" -d /build/.tmp && \
        mv "/build/.tmp/$BIN_PATH" /build/rustfs; \
      fi; \
    fi; \
    [ -x /build/rustfs ] || { echo "rustfs binary not found in asset" >&2; exit 1; }; \
    chmod +x /build/rustfs; \
    rm -rf rustfs.zip /build/.tmp || true

COPY scripts/download_rc.sh /usr/local/bin/download_rc.sh
RUN sh /usr/local/bin/download_rc.sh "$TARGETARCH" musl "$RC_RELEASE" /build/rc


# Candidate packaging supplies the accepted executables from verified archives.
# The default download stage remains available for local image builds.
FROM scratch AS supplied
ARG TARGETARCH
COPY .release-inputs/${TARGETARCH}/ /build/

FROM ${BINARY_SOURCE} AS build

FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e

ARG RELEASE=latest
ARG BUILD_DATE
ARG VCS_REF

LABEL name="RustFS" \
      vendor="RustFS Team" \
      maintainer="RustFS Team <dev@rustfs.com>" \
      version="v${RELEASE#v}" \
      release="${RELEASE}" \
      build-date="${BUILD_DATE}" \
      vcs-ref="${VCS_REF}" \
      summary="High-performance distributed object storage system compatible with S3 API" \
      description="RustFS is a distributed object storage system written in Rust, supporting erasure coding, multi-tenant management, and observability." \
      url="https://rustfs.com" \
      license="Apache-2.0"

# Upgrade base-image packages so published images pick up security fixes
# (e.g. openssl/libssl3 CVEs) without waiting for a new Alpine point release.
RUN apk upgrade --no-cache && \
    apk add --no-cache \
    ca-certificates \
    coreutils \
    curl \
    jq \
    tzdata \
    && test "$(TZ=Asia/Kolkata date +%z)" = "+0530"

COPY --from=build /build/rustfs /usr/bin/rustfs
COPY --from=build /build/rc /usr/bin/rc
COPY entrypoint.sh /etc/rustfs/entrypoint.sh
COPY bootstrap/ /etc/rustfs/bootstrap/

RUN chmod +x /usr/bin/rustfs /usr/bin/rc /etc/rustfs/entrypoint.sh && \
    ln -s /etc/rustfs/entrypoint.sh /entrypoint.sh

RUN addgroup -g 10001 -S rustfs && \
    adduser -u 10001 -G rustfs -S rustfs -D && \
    mkdir -p /data/.rustfs/events /data/.rustfs/audit /logs /opt/rustfs && \
    ln -s /data/.rustfs/events /opt/rustfs/events && \
    ln -s /data/.rustfs/audit /opt/rustfs/audit && \
    chown -R rustfs:rustfs /data /logs && \
    chmod 0750 /data /logs

ENV RUSTFS_ADDRESS=":9000" \
    RUSTFS_CONSOLE_ADDRESS=":9001" \
    RUSTFS_ADMIN_LEGACY_ON_S3="false" \
    RUSTFS_CONSOLE_CORS_ALLOWED_ORIGINS="*" \
    RUSTFS_VOLUMES="/data" \
    RUSTFS_OBS_LOGGER_LEVEL=warn \
    RUSTFS_OBS_LOG_DIRECTORY=/logs \
    RUSTFS_OBS_ENVIRONMENT=production
    
EXPOSE 9000

VOLUME ["/data"]

USER rustfs

ENTRYPOINT ["/etc/rustfs/entrypoint.sh"]

CMD ["rustfs"]
