#!/usr/bin/env bash
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
script="$root/scripts/build-selective-thinlto.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
unset CARGO_BUILD_TARGET RUSTC_WORKSPACE_WRAPPER RUSTC_WRAPPER RUSTFS_THINLTO_CACHE

if RUSTC_WRAPPER=other "$script" 2>"$tmp/error"; then
    echo 'Unexpectedly replaced an existing compiler wrapper' >&2
    exit 1
fi
grep -q 'compiler wrapper' "$tmp/error"

# Inspect exactly what rustc would receive, including arguments containing spaces.
export RUSTFS_THINLTO_CACHE="$tmp/cache dir" RUSTFS_LLD_DIR="$tmp/ld dir" CARGO_BUILD_JOBS=4
args=(--crate-name rustfs_ecstore -C linker-plugin-lto --out-dir "$tmp/with spaces")
diff -u <(printf '%s\n' "${args[@]}") <("$script" printf '%s\n' "${args[@]}")
args=(--crate-name arrow_array -C linker-plugin-lto)
diff -u <(printf '%s\n' "${args[@]}" -Clinker-plugin-lto=no -Clto=off -Cembed-bitcode=no) \
    <("$script" printf '%s\n' "${args[@]}")
args=(--crate-name arrow_array --crate-type lib -C opt-level=3)
diff -u <(printf '%s\n' "${args[@]}") <("$script" printf '%s\n' "${args[@]}")
"$script" printf '%s\n' --crate-name rustfs -C lto=thin >"$tmp/link"
grep -Fxq -- "-Clink-arg=-B$RUSTFS_LLD_DIR" "$tmp/link"
grep -Fxq -- "-Clink-arg=--thinlto-cache-dir=$RUSTFS_THINLTO_CACHE" "$tmp/link"
grep -Fxq -- '-Clink-arg=-Wl,--thinlto-jobs=4' "$tmp/link"
if "$script" false --crate-name rustfs -C lto=thin; then
    echo 'Compiler failures must propagate' >&2
    exit 1
fi

# A user's configured build.target must not redirect the executable.
unset RUSTFS_THINLTO_CACHE RUSTFS_LLD_DIR
export CARGO_TARGET_DIR="$tmp/target dir" RUSTC="$tmp/rustc"
export PATH="$tmp:$PATH"
cat >"$RUSTC" <<'EOF'
#!/usr/bin/env bash
case "$1" in
    --print) echo "$CARGO_TARGET_DIR" ;;
    -vV) echo 'host: x86_64-unknown-linux-gnu' ;;
esac
EOF
cat >"$tmp/cargo" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ "$*" == 'build --locked --release --target x86_64-unknown-linux-gnu -p rustfs --bin rustfs --timings' ]]
[[ -x "$RUSTC_WRAPPER" && -d "$RUSTFS_THINLTO_CACHE" ]]
[[ "$CARGO_BUILD_BUILD_DIR" == "$CARGO_TARGET_DIR"/build-* ]]
EOF
lld="$CARGO_TARGET_DIR/lib/rustlib/x86_64-unknown-linux-gnu/bin/gcc-ld/ld.lld"
mkdir -p "$(dirname "$lld")"
touch "$lld"
chmod +x "$RUSTC" "$tmp/cargo" "$lld"
output=$("$script")
[[ "$output" == "$CARGO_TARGET_DIR/selective-thinlto/x86_64-unknown-linux-gnu/release/rustfs" ]]
