#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

ENTRYPOINT="$ROOT_DIR/entrypoint.sh"

# Warn-path cases run the entrypoint through to `exec /usr/bin/rustfs`; on a
# host that actually has the binary they would start real servers and hang.
if [ -e /usr/bin/rustfs ]; then
  echo "refusing to run: /usr/bin/rustfs exists on this host" >&2
  exit 1
fi

assert_contains() {
  if ! grep -q "$2" "$1"; then
    echo "Expected ${1##*/} to contain: $2" >&2
    cat "$1" >&2
    exit 1
  fi
}

assert_lacks() {
  if grep -q "$2" "$1"; then
    echo "Expected ${1##*/} to not contain: $2" >&2
    cat "$1" >&2
    exit 1
  fi
}

assert_contains_fixed() {
  if ! grep -Fq -- "$2" "$1"; then
    echo "Expected ${1##*/} to contain: $2" >&2
    cat "$1" >&2
    exit 1
  fi
}

final_stage_runs_as_rustfs() {
  awk '
    /^FROM[[:space:]]/ { user_line = 0; entry_line = 0; user_name = ""; next }
    /^USER[[:space:]]/ { user_line = NR; user_name = $2 }
    /^ENTRYPOINT/ { entry_line = NR }
    END { exit !(user_line != 0 && entry_line != 0 && user_line < entry_line && user_name == "rustfs") }
  ' "$1"
}

# Every image that ships the entrypoint must not bake root credentials into
# its ENV — with hard-fail enforcement gone, this guard is the remaining
# teeth of the "no built-in default credentials" policy.
for dockerfile in Dockerfile Dockerfile.glibc Dockerfile.source Dockerfile.decommission-local; do
  if grep -Eq 'RUSTFS_(ACCESS|SECRET)_KEY=' "$ROOT_DIR/$dockerfile"; then
    echo "$dockerfile must not bake root credentials into image ENV" >&2
    exit 1
  fi
  assert_contains "$ROOT_DIR/$dockerfile" "bootstrap/"
  assert_contains "$ROOT_DIR/$dockerfile" "/etc/rustfs/entrypoint.sh"
  assert_contains "$ROOT_DIR/$dockerfile" "/usr/bin/rc"
  if ! final_stage_runs_as_rustfs "$ROOT_DIR/$dockerfile"; then
    echo "$dockerfile must switch to USER rustfs before ENTRYPOINT in its final stage" >&2
    exit 1
  fi
done

cat > "$TMP_DIR/Dockerfile.builder-user" <<'EOF'
FROM alpine AS builder
USER rustfs
ENTRYPOINT ["/bin/true"]
FROM alpine
ENTRYPOINT ["/bin/true"]
EOF
if final_stage_runs_as_rustfs "$TMP_DIR/Dockerfile.builder-user"; then
  echo "guard must reject a builder-stage USER when the final stage has none" >&2
  exit 1
fi

cat > "$TMP_DIR/Dockerfile.root-after-user" <<'EOF'
FROM alpine
USER rustfs
ENTRYPOINT ["/bin/true"]
USER root
EOF
if final_stage_runs_as_rustfs "$TMP_DIR/Dockerfile.root-after-user"; then
  echo "guard must reject USER root after the entrypoint's USER rustfs" >&2
  exit 1
fi

compose_file="$ROOT_DIR/docker-compose.decommission.yml"
assert_contains "$compose_file" "rustfs-decommission-init:"
assert_contains "$compose_file" 'user: "0:0"'
assert_contains "$compose_file" "condition: service_completed_successfully"
assert_contains_fixed "$compose_file" "RUSTFS_HOST_UID: \"\${RUSTFS_HOST_UID:-10001}\""
assert_contains_fixed "$compose_file" "RUSTFS_HOST_GID: \"\${RUSTFS_HOST_GID:-10001}\""
assert_contains_fixed "$compose_file" "uid=\"\$\${RUSTFS_HOST_UID:-10001}\""
assert_contains_fixed "$compose_file" "gid=\"\$\${RUSTFS_HOST_GID:-10001}\""
assert_contains_fixed "$compose_file" "RUSTFS_HOST_UID must be a non-negative integer"
assert_contains_fixed "$compose_file" "RUSTFS_HOST_GID must be a non-negative integer"
assert_contains_fixed "$compose_file" "chown -Rh -- \"\$\$uid:\$\$gid\" /data /logs"
assert_contains_fixed "$compose_file" 'user: "${RUSTFS_HOST_UID:-10001}:${RUSTFS_HOST_GID:-10001}"'

main_compose="$ROOT_DIR/docker-compose.yml"
assert_contains "$main_compose" "rustfs-init:"
assert_contains "$main_compose" 'user: "0:0"'
assert_contains "$main_compose" "condition: service_completed_successfully"
assert_contains_fixed "$main_compose" 'user: "${RUSTFS_HOST_UID:-10001}:${RUSTFS_HOST_GID:-10001}"'
assert_contains_fixed "$main_compose" "RUSTFS_HOST_UID must be a non-negative integer"
assert_contains_fixed "$main_compose" "chown -Rh -- \"\$\$uid:\$\$gid\" /data /app/logs"

source_dockerfile="$ROOT_DIR/Dockerfile.source"
for dir in 0 1 2 3; do
  assert_contains_fixed "$source_dockerfile" "/data/rustfs$dir"
done
observability_compose="$ROOT_DIR/.docker/compose/docker-compose.observability.yaml"
assert_lacks "$observability_compose" '/root/data'
assert_contains_fixed "$observability_compose" '/data/target/volume/test{1...4}'

recovery_script="$ROOT_DIR/scripts/test/decommission_tier_lifecycle_recovery.sh"
assert_contains_fixed "$recovery_script" "RUSTFS_HOST_UID=\"\${RUSTFS_HOST_UID:-\$(id -u)}\""
assert_contains_fixed "$recovery_script" "RUSTFS_HOST_GID=\"\${RUSTFS_HOST_GID:-\$(id -g)}\""

if [ "$(jq -c . "$ROOT_DIR/bootstrap/buckets.json")" != "[]" ]; then
  echo "The bundled default buckets.json must be an empty array" >&2
  exit 1
fi
jq -e 'keys == ["block_public_acls", "block_public_policy", "ignore_public_acls", "restrict_public_buckets"] and all(.[]; . == true)' \
  "$ROOT_DIR/bootstrap/public-access-block.json" >/dev/null

# The test environment has no /usr/bin/rustfs, so a run that passes credential
# validation still exits non-zero at exec time. "Starting: /usr/bin/rustfs" on
# stdout is the proof that validation let startup proceed.
run_expect_start() {
  label="$1"
  expected="$2"
  shift 2

  log_file="$TMP_DIR/$label.log"
  env -i PATH="$PATH" RUSTFS_BOOTSTRAP_DIR="$ROOT_DIR/bootstrap" RUSTFS_VOLUMES="$TMP_DIR/data" RUSTFS_OBS_LOG_DIRECTORY= "$@" sh "$ENTRYPOINT" rustfs >"$log_file" 2>&1 || true

  assert_contains "$log_file" "$expected"
  assert_contains "$log_file" "Starting: /usr/bin/rustfs"
  assert_lacks "$log_file" "^ERROR:"
}

run_expect_failure() {
  label="$1"
  expected="$2"
  shift 2

  log_file="$TMP_DIR/$label.log"
  if env -i PATH="$PATH" RUSTFS_BOOTSTRAP_DIR="$ROOT_DIR/bootstrap" RUSTFS_VOLUMES="$TMP_DIR/data" RUSTFS_OBS_LOG_DIRECTORY= "$@" sh "$ENTRYPOINT" rustfs >"$log_file" 2>&1; then
    echo "Expected $label to fail" >&2
    exit 1
  fi

  assert_contains "$log_file" "$expected"
  assert_lacks "$log_file" "Starting: /usr/bin/rustfs"
}

# CLI-flag variants cannot go through the env-pair helpers, so they run
# inline with the same assertions.
run_cli_expect_start() {
  label="$1"
  expected="$2"
  shift 2

  log_file="$TMP_DIR/$label.log"
  env -i PATH="$PATH" RUSTFS_BOOTSTRAP_DIR="$ROOT_DIR/bootstrap" RUSTFS_VOLUMES="$TMP_DIR/data" RUSTFS_OBS_LOG_DIRECTORY= RUSTFS_SECRET_KEY=custom-secret sh "$ENTRYPOINT" rustfs "$@" >"$log_file" 2>&1 || true

  assert_contains "$log_file" "$expected"
  assert_contains "$log_file" "Starting: /usr/bin/rustfs"
  assert_lacks "$log_file" "^ERROR:"
}

run_cli_expect_failure() {
  label="$1"
  expected="$2"
  shift 2

  log_file="$TMP_DIR/$label.log"
  if env -i PATH="$PATH" RUSTFS_BOOTSTRAP_DIR="$ROOT_DIR/bootstrap" RUSTFS_VOLUMES="$TMP_DIR/data" RUSTFS_OBS_LOG_DIRECTORY= RUSTFS_SECRET_KEY=custom-secret sh "$ENTRYPOINT" rustfs "$@" >"$log_file" 2>&1; then
    echo "Expected $label to fail" >&2
    exit 1
  fi

  assert_contains "$log_file" "$expected"
  assert_lacks "$log_file" "Starting: /usr/bin/rustfs"
}

# Missing credentials warn for both keys but still start.
run_expect_start \
  "missing-both" \
  "WARNING: RUSTFS_ACCESS_KEY or RUSTFS_ACCESS_KEY_FILE is not set"
assert_contains "$TMP_DIR/missing-both.log" "WARNING: RUSTFS_SECRET_KEY or RUSTFS_SECRET_KEY_FILE is not set"

run_expect_start \
  "missing-secret" \
  "WARNING: RUSTFS_SECRET_KEY or RUSTFS_SECRET_KEY_FILE is not set" \
  RUSTFS_ACCESS_KEY=custom-access

# Default credentials warn but still start, via env, CLI flag (both forms),
# and file.
run_expect_start \
  "default-access-env" \
  "WARNING: RUSTFS_ACCESS_KEY uses the default rustfsadmin credential" \
  RUSTFS_ACCESS_KEY=rustfsadmin \
  RUSTFS_SECRET_KEY=custom-secret

run_expect_start \
  "default-secret-env" \
  "WARNING: RUSTFS_SECRET_KEY uses the default rustfsadmin credential" \
  RUSTFS_ACCESS_KEY=custom-access \
  RUSTFS_SECRET_KEY=rustfsadmin

run_cli_expect_start \
  "default-access-cli" \
  "WARNING: RUSTFS_ACCESS_KEY uses the default rustfsadmin credential" \
  --access-key rustfsadmin

run_cli_expect_start \
  "default-access-cli-equals" \
  "WARNING: RUSTFS_ACCESS_KEY uses the default rustfsadmin credential" \
  --access-key=rustfsadmin

default_access_file="$TMP_DIR/default-access-key"
printf 'rustfsadmin\n' >"$default_access_file"
run_expect_start \
  "default-access-file" \
  "WARNING: RUSTFS_ACCESS_KEY_FILE contains the default rustfsadmin credential" \
  RUSTFS_ACCESS_KEY_FILE="$default_access_file" \
  RUSTFS_SECRET_KEY=custom-secret

# CRLF-edited default-credential files must still be detected (the binary
# trims before comparing, so must we).
crlf_default_file="$TMP_DIR/crlf-default-access-key"
printf 'rustfsadmin\r\n' >"$crlf_default_file"
run_expect_start \
  "default-access-file-crlf" \
  "WARNING: RUSTFS_ACCESS_KEY_FILE contains the default rustfsadmin credential" \
  RUSTFS_ACCESS_KEY_FILE="$crlf_default_file" \
  RUSTFS_SECRET_KEY=custom-secret

# A newline-less secret file (printf/echo -n style) is well-formed: the
# binary accepts it, so the entrypoint must not reject it as empty.
no_newline_file="$TMP_DIR/no-newline-access-key"
printf 'custom-access' >"$no_newline_file"
run_expect_start \
  "proper-access-file-no-newline" \
  "Starting: /usr/bin/rustfs" \
  RUSTFS_ACCESS_KEY_FILE="$no_newline_file" \
  RUSTFS_SECRET_KEY=custom-secret
assert_lacks "$TMP_DIR/proper-access-file-no-newline.log" "WARNING:"

# Proper credentials start with no credential diagnostics at all.
run_expect_start \
  "proper-creds" \
  "Starting: /usr/bin/rustfs" \
  RUSTFS_ACCESS_KEY=custom-access \
  RUSTFS_SECRET_KEY=custom-secret
assert_lacks "$TMP_DIR/proper-creds.log" "WARNING:"

# CLI credential values must never appear in the startup log, in either the
# separate-argument or the --flag=value form.
run_cli_expect_start \
  "redacted-cli-access" \
  "Starting: /usr/bin/rustfs --access-key <redacted>" \
  --access-key custom-access
assert_lacks "$TMP_DIR/redacted-cli-access.log" "custom-access"

run_cli_expect_start \
  "redacted-cli-access-equals" \
  "Starting: /usr/bin/rustfs --access-key=<redacted>" \
  --access-key=custom-access
assert_lacks "$TMP_DIR/redacted-cli-access-equals.log" "custom-access"

secret_cli_log="$TMP_DIR/redacted-cli-secret.log"
env -i PATH="$PATH" RUSTFS_BOOTSTRAP_DIR="$ROOT_DIR/bootstrap" RUSTFS_VOLUMES="$TMP_DIR/data" RUSTFS_OBS_LOG_DIRECTORY= \
  sh "$ENTRYPOINT" rustfs --secret-key custom-secret >"$secret_cli_log" 2>&1 || true
assert_contains "$secret_cli_log" "Starting: /usr/bin/rustfs --secret-key <redacted>"
assert_lacks "$secret_cli_log" "custom-secret"

secret_cli_equals_log="$TMP_DIR/redacted-cli-secret-equals.log"
env -i PATH="$PATH" RUSTFS_BOOTSTRAP_DIR="$ROOT_DIR/bootstrap" RUSTFS_VOLUMES="$TMP_DIR/data" RUSTFS_OBS_LOG_DIRECTORY= \
  sh "$ENTRYPOINT" rustfs --secret-key=custom-secret >"$secret_cli_equals_log" 2>&1 || true
assert_contains "$secret_cli_equals_log" "Starting: /usr/bin/rustfs --secret-key=<redacted>"
assert_lacks "$secret_cli_equals_log" "custom-secret"

# Malformed configuration still fails hard: conflicting sources, unreadable
# credential files, empty values, and flags missing their argument must stop
# the container before startup.
conflict_file="$TMP_DIR/conflict-access-key"
printf 'custom-access\n' >"$conflict_file"
run_expect_failure \
  "conflict-access-sources" \
  "ERROR: Set either RUSTFS_ACCESS_KEY or RUSTFS_ACCESS_KEY_FILE, not both." \
  RUSTFS_ACCESS_KEY=custom-access \
  RUSTFS_ACCESS_KEY_FILE="$conflict_file" \
  RUSTFS_SECRET_KEY=custom-secret

run_expect_failure \
  "unreadable-access-file" \
  "ERROR: RUSTFS_ACCESS_KEY_FILE points to an unreadable file." \
  RUSTFS_ACCESS_KEY_FILE="$TMP_DIR/does-not-exist" \
  RUSTFS_SECRET_KEY=custom-secret

run_cli_expect_failure \
  "empty-access-cli-value" \
  "ERROR: RUSTFS_ACCESS_KEY must not be empty." \
  --access-key=

# Present-but-empty env vars (e.g. an unexpanded compose interpolation) are
# malformed values, not missing credentials — the binary would otherwise run
# with an empty root credential.
run_expect_failure \
  "empty-access-env-value" \
  "ERROR: RUSTFS_ACCESS_KEY must not be empty." \
  RUSTFS_ACCESS_KEY= \
  RUSTFS_SECRET_KEY=custom-secret

run_expect_failure \
  "empty-access-file-env-value" \
  "ERROR: RUSTFS_ACCESS_KEY_FILE must not be empty." \
  RUSTFS_ACCESS_KEY_FILE= \
  RUSTFS_SECRET_KEY=custom-secret

# Whitespace-only values trim to empty in the binary, so they must hit the
# same empty-value hard failure instead of starting with an empty credential.
run_expect_failure \
  "whitespace-access-env-value" \
  "ERROR: RUSTFS_ACCESS_KEY must not be empty." \
  RUSTFS_ACCESS_KEY=" " \
  RUSTFS_SECRET_KEY=custom-secret

run_cli_expect_failure \
  "access-flag-missing-argument" \
  "ERROR: --access-key requires a value." \
  --access-key

# Non-server commands skip credential validation entirely.
cargo_log="$TMP_DIR/cargo.log"
toolchain_env=(PATH="$PATH")
[ "${HOME+x}" = x ] && toolchain_env+=(HOME="$HOME")
[ "${CARGO_HOME+x}" = x ] && toolchain_env+=(CARGO_HOME="$CARGO_HOME")
[ "${RUSTUP_HOME+x}" = x ] && toolchain_env+=(RUSTUP_HOME="$RUSTUP_HOME")
if ! env -i "${toolchain_env[@]}" RUSTFS_VOLUMES="$TMP_DIR/data" RUSTFS_OBS_LOG_DIRECTORY= sh "$ENTRYPOINT" cargo --version >"$cargo_log" 2>&1; then
  echo "Expected cargo passthrough to skip server credential checks" >&2
  cat "$cargo_log" >&2
  exit 1
fi
assert_lacks "$cargo_log" "RUSTFS_ACCESS_KEY"
assert_lacks "$cargo_log" "RUSTFS_SECRET_KEY"

echo "entrypoint credential policy tests passed"
