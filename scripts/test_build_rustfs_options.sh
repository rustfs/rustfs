#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

BIN_DIR="$TMP_DIR/bin"
PROJECT_DIR="$TMP_DIR/project"
mkdir -p "$BIN_DIR" "$PROJECT_DIR/rustfs"

cp "$ROOT_DIR/build-rustfs.sh" "$PROJECT_DIR/build-rustfs.sh"
touch "$PROJECT_DIR/Cargo.toml" "$PROJECT_DIR/rustfs/build.rs"
chmod +x "$PROJECT_DIR/build-rustfs.sh"

cat >"$BIN_DIR/rustup" <<'STUB'
#!/usr/bin/env bash
exit 0
STUB

cat >"$BIN_DIR/git" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  describe)
    echo "v-test"
    ;;
  rev-parse)
    echo "deadbee"
    ;;
  *)
    exit 0
    ;;
esac
STUB

cat >"$BIN_DIR/cargo" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail

printf '%s\n' "$*" >>"${CARGO_LOG:?}"
if [[ -n "${RUSTFLAGS_LOG:-}" ]]; then
  printf 'RUSTFLAGS=<%s>\n' "${RUSTFLAGS:-}" >>"$RUSTFLAGS_LOG"
fi
if [[ -n "${CARGO_ARG_LOG:-}" ]]; then
  i=0
  for arg in "$@"; do
    printf 'ARG[%d]=<%s>\n' "$i" "$arg" >>"$CARGO_ARG_LOG"
    i=$((i + 1))
  done
fi

target=""
binary="rustfs"
profile="debug"
prev=""
for arg in "$@"; do
  if [[ "$prev" == "--target" ]]; then
    target="$arg"
  fi
  if [[ "$prev" == "--bin" ]]; then
    binary="$arg"
  fi
  if [[ "$arg" == "--release" ]]; then
    profile="release"
  fi
  prev="$arg"
done

case "$binary" in
  rustfs|rustfs-cli) ;;
  *) exit 1 ;;
esac

if [[ -n "$target" ]]; then
  if [[ "$target" == *windows* ]]; then
    binary+=".exe"
  fi
  mkdir -p "target/$target/$profile"
  printf '#!/usr/bin/env bash\nexit 0\n' >"target/$target/$profile/$binary"
  chmod +x "target/$target/$profile/$binary"
fi
STUB

chmod +x "$BIN_DIR/rustup" "$BIN_DIR/git" "$BIN_DIR/cargo"

run_log="$TMP_DIR/run.log"
cargo_log="$TMP_DIR/cargo.log"
rustflags_log="$TMP_DIR/rustflags.log"
(
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$cargo_log" RUSTFLAGS_LOG="$rustflags_log" ./build-rustfs.sh \
    --dev \
    --no-console \
    --skip-verification \
    --output-dir "$TMP_DIR/out" \
    --features webdav >"$run_log"
)

grep -q -- "Features: webdav" "$run_log"
grep -q -- "--features webdav" "$cargo_log"
grep -q -- "-p rustfs --bin rustfs " "$cargo_log"
if grep -q -- "--bins" "$cargo_log"; then
  echo "The server build should not link the CLI" >&2
  exit 1
fi

(
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$TMP_DIR/cli.log" ./build-rustfs.sh \
    --no-console --binary-name rustfs-cli --output-dir "$TMP_DIR/out-cli" >"$TMP_DIR/run-cli.log"
)
grep -q -- "--release .*--bin rustfs-cli" "$TMP_DIR/cli.log"
test -x "$TMP_DIR/out-cli/"*/rustfs-cli

ln -s cargo "$BIN_DIR/cross"
(
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$TMP_DIR/windows.log" ./build-rustfs.sh \
    --no-console --platform x86_64-pc-windows-msvc --binary-name rustfs.exe \
    --output-dir "$TMP_DIR/out-win" >"$TMP_DIR/run-win.log"
)
grep -q -- "--bin rustfs$" "$TMP_DIR/windows.log"
test -x "$TMP_DIR/out-win/x86_64-pc-windows-msvc/rustfs.exe"

if (
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$TMP_DIR/unknown.log" ./build-rustfs.sh \
    --no-console --binary-name unknown --output-dir "$TMP_DIR/out-unknown" >"$TMP_DIR/run-unknown.log" 2>&1
); then
  echo "An unknown binary target must fail" >&2
  exit 1
fi
grep -q -- "--bin unknown" "$TMP_DIR/unknown.log"

if grep -q -- "--cfg tokio_unstable" "$rustflags_log"; then
  echo "Default build must not enable tokio_unstable" >&2
  exit 1
fi

mkdir -p "$PROJECT_DIR/crates/build-info" "$PROJECT_DIR/crates/console-assets"
touch -t 202001010000 \
  "$PROJECT_DIR/rustfs/build.rs" \
  "$PROJECT_DIR/crates/build-info/build.rs" \
  "$PROJECT_DIR/crates/console-assets/build.rs"
(
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$cargo_log" ./build-rustfs.sh \
    --dev \
    --no-console \
    --skip-verification \
    --output-dir "$TMP_DIR/out-touch" >"$TMP_DIR/run-touch.log"
)
if [[ ! "$PROJECT_DIR/crates/build-info/build.rs" -nt "$PROJECT_DIR/rustfs/build.rs" ]]; then
  echo "Expected build-rustfs.sh to refresh crates/build-info/build.rs without touching rustfs/build.rs" >&2
  exit 1
fi
if [[ ! "$PROJECT_DIR/crates/console-assets/build.rs" -nt "$PROJECT_DIR/rustfs/build.rs" ]]; then
  echo "Expected build-rustfs.sh to refresh crates/console-assets/build.rs without touching rustfs/build.rs" >&2
  exit 1
fi

short_run_log="$TMP_DIR/run-short.log"
short_cargo_log="$TMP_DIR/cargo-short.log"
(
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$short_cargo_log" ./build-rustfs.sh \
    --dev \
    --no-console \
    --skip-verification \
    --output-dir "$TMP_DIR/out-short" \
    -f full >"$short_run_log"
)

grep -q -- "Features: full" "$short_run_log"
grep -q -- "--features full" "$short_cargo_log"

multi_run_log="$TMP_DIR/run-multi.log"
multi_cargo_log="$TMP_DIR/cargo-multi.log"
multi_arg_log="$TMP_DIR/cargo-multi-args.log"
(
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$multi_cargo_log" CARGO_ARG_LOG="$multi_arg_log" ./build-rustfs.sh \
    --dev \
    --no-console \
    --skip-verification \
    --output-dir "$TMP_DIR/out-multi" \
    --features "webdav full" >"$multi_run_log"
)

grep -q -- "Features: webdav full" "$multi_run_log"
features_arg_line=$(awk '/^ARG\[[0-9]+\]=<--features>$/ { print NR; exit }' "$multi_arg_log")
if [[ -z "$features_arg_line" ]]; then
  echo "Expected cargo argv to include --features" >&2
  exit 1
fi

features_value_line=$(sed -n "$((features_arg_line + 1))p" "$multi_arg_log")
if ! grep -q -E '^ARG\[[0-9]+\]=<webdav full>$' <<<"$features_value_line"; then
  echo "Expected --features value to remain one cargo argument" >&2
  exit 1
fi

if tail -n +"$((features_arg_line + 2))" "$multi_arg_log" | grep -q -E '^ARG\[[0-9]+\]=<full>$'; then
  echo "Expected space-separated feature list to remain one cargo argument" >&2
  exit 1
fi

missing_log="$TMP_DIR/missing.log"
if (
  cd "$PROJECT_DIR"
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$cargo_log" ./build-rustfs.sh --features >"$missing_log" 2>&1
); then
  echo "Expected --features without a value to fail" >&2
  exit 1
fi

grep -q -- "Missing value for --features" "$missing_log"

cat >"$BIN_DIR/docker" <<'STUB'
#!/usr/bin/env sh
echo "Docker was invoked for an invalid option" >&2
exit 2
STUB
chmod +x "$BIN_DIR/docker"

for option in --registry --namespace --platforms --release --channel; do
  for next in "" --push; do
    if PATH="$BIN_DIR:$PATH" bash "$ROOT_DIR/docker-buildx.sh" "$option" "$next" >"$missing_log" 2>&1; then
      echo "Expected $option without a value to fail" >&2
      exit 1
    fi
    grep -qF -- "Error: $option requires a value" "$missing_log"
  done
done

# cargo run builds its selected binary. A separate cargo build would also link
# the CLI and, for run.sh, compile a second profile.
(
  cd "$PROJECT_DIR"
  mkdir -p rustfs/static
  mkdir -p scripts/release
  cp "$ROOT_DIR/scripts/release/"{candidate,console_assets}.py scripts/release/
  printf '<html></html>\n' > rustfs/static/index.html
  printf '%s\n' /rustfs/admin/v5/apiCapabilities /rustfs/admin/v5/account:checkPermissions \
    /rustfs/admin/auth/v5/oidc > rustfs/static/app.js
  printf '%s\n' /rustfs/admin/v3/info > rustfs/static/stale.js
  if PATH="$BIN_DIR:$PATH" CARGO_LOG="$TMP_DIR/stale.log" ./build-rustfs.sh --dev --skip-verification \
      >"$TMP_DIR/stale-console.log" 2>&1; then
    echo "The build accepted an incompatible Console" >&2
    exit 1
  fi
  grep -q 'legacy Admin dependency' "$TMP_DIR/stale-console.log"
  test ! -s "$TMP_DIR/stale.log"
  rm rustfs/static/stale.js
  PATH="$BIN_DIR:$PATH" CARGO_LOG="$TMP_DIR/embedded.log" ./build-rustfs.sh --dev --skip-verification \
    --output-dir "$TMP_DIR/embedded" >/dev/null
  grep -Eq -- '-p rustfs --bin rustfs( |$)' "$TMP_DIR/embedded.log"
  unset SKIP_BUILD
  export PATH="$BIN_DIR:$PATH"
  CARGO_LOG="$TMP_DIR/run-sh.log" bash "$ROOT_DIR/scripts/run.sh" > /dev/null
  test "$(cat "$TMP_DIR/run-sh.log")" = "run --profile release --bin rustfs"
  if command -v pwsh >/dev/null; then
    CARGO_LOG="$TMP_DIR/run-ps.log" pwsh -NoProfile -File "$ROOT_DIR/scripts/run.ps1" > /dev/null
    test "$(cat "$TMP_DIR/run-ps.log")" = "run --bin rustfs"
  fi
)
