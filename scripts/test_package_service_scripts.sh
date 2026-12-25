#!/usr/bin/env bash

set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
generator="${repo_root}/scripts/release/package_service_scripts.sh"
test_tmp=$(mktemp -d)
trap 'rm -rf "$test_tmp"' EXIT

mkdir -p "${test_tmp}/bin"
mkdir -p "${test_tmp}/run/systemd/system"
mkdir -p "${test_tmp}/etc/systemd/system" "${test_tmp}/lib/systemd/system" "${test_tmp}/usr/local/bin"
cat > "${test_tmp}/bin/getent" <<'SCRIPT'
#!/bin/sh
exit 0
SCRIPT
cat > "${test_tmp}/bin/mkdir" <<'SCRIPT'
#!/bin/sh
exit 0
SCRIPT
cat > "${test_tmp}/bin/chown" <<'SCRIPT'
#!/bin/sh
if [ -n "${PACKAGE_PERM_LOG:-}" ]; then
    printf 'chown %s\n' "$*" >> "$PACKAGE_PERM_LOG"
fi
exit 0
SCRIPT
cat > "${test_tmp}/bin/chmod" <<'SCRIPT'
#!/bin/sh
if [ -n "${PACKAGE_PERM_LOG:-}" ]; then
    printf 'chmod %s\n' "$*" >> "$PACKAGE_PERM_LOG"
fi
exit 0
SCRIPT
cat > "${test_tmp}/bin/systemctl" <<'SCRIPT'
#!/bin/sh
printf 'systemctl %s\n' "$*" >> "$PACKAGE_SCRIPT_LOG"
case "$1" in
    is-active) exit "${SYSTEMCTL_ACTIVE_EXIT:-0}" ;;
    show) printf '%s\n' "${SYSTEMCTL_NEED_RELOAD:-no}" ;;
    daemon-reload) exit "${SYSTEMCTL_RELOAD_EXIT:-0}" ;;
esac
SCRIPT
cat > "${test_tmp}/bin/deb-systemd-invoke" <<'SCRIPT'
#!/bin/sh
printf 'deb-systemd-invoke %s\n' "$*" >> "$PACKAGE_SCRIPT_LOG"
SCRIPT
chmod +x "${test_tmp}/bin/"*

export PATH="${test_tmp}/bin:${PATH}"
export PACKAGE_SCRIPT_LOG="${test_tmp}/calls"

run_script() {
  local name=$1
  shift
  "$generator" "$name" |
    sed \
      -e "s#/run/systemd/system#${test_tmp}/run/systemd/system#g" \
      -e "s#/run/rustfs-package-upgrade-was-active#${test_tmp}/run/rustfs-package-upgrade-was-active#g" \
      -e "s#/run/rustfs-package-unit-before#${test_tmp}/run/rustfs-package-unit-before#g" \
      -e "s#/lib/systemd/system#${test_tmp}/lib/systemd/system#g" \
      -e "s#/etc/systemd/system#${test_tmp}/etc/systemd/system#g" \
      -e "s#/usr/local/bin/rustfs#${test_tmp}/usr/local/bin/rustfs#g" \
      -e "s#/etc/default/rustfs#${test_tmp}/etc/default/rustfs#g" \
      > "${test_tmp}/${name}"
  /bin/chmod +x "${test_tmp}/${name}"
  "${test_tmp}/${name}" "$@"
}

assert_log() {
  local expected=$1
  printf '%s\n' "$expected" > "${test_tmp}/expected"
  diff -u "${test_tmp}/expected" "$PACKAGE_SCRIPT_LOG"
}

assert_preinstall_denied() {
  local script=$1 reason=$2
  shift 2
  if run_script "$script" "$@" > "${test_tmp}/failure" 2>&1; then
    echo "FAIL: $script did not detect $reason" >&2
    exit 1
  fi
  grep -F "$reason" "${test_tmp}/failure" > /dev/null
  [[ ! -e $unit_state ]]
  [[ ! -s $PACKAGE_SCRIPT_LOG ]]
}

unit="${test_tmp}/lib/systemd/system/rustfs.service"
unit_state="${test_tmp}/run/rustfs-package-unit-before"

: > "$PACKAGE_SCRIPT_LOG"
touch "${test_tmp}/usr/local/bin/rustfs"
assert_preinstall_denied before-install 'script-installed RustFS binary' install
assert_preinstall_denied rpm-before-install 'script-installed RustFS binary'
rm "${test_tmp}/usr/local/bin/rustfs"
touch "${test_tmp}/etc/systemd/system/rustfs.service"
assert_preinstall_denied before-install 'shadows the packaged RustFS service' upgrade 1.0.1
assert_preinstall_denied rpm-before-upgrade 'shadows the packaged RustFS service'
rm "${test_tmp}/etc/systemd/system/rustfs.service"
ln -s /dev/null "${test_tmp}/etc/systemd/system/rustfs.service"
run_script before-install install
printf '%s\n' '[Service]' 'ExecStart=/usr/bin/rustfs server' > "$unit"
run_script after-install configure
assert_log 'systemctl daemon-reload'
[[ ! -e $unit_state ]]
rm "${test_tmp}/etc/systemd/system/rustfs.service"

: > "$PACKAGE_SCRIPT_LOG"
run_script before-remove upgrade 1.0.0
assert_log 'systemctl is-active --quiet rustfs'
marker="${test_tmp}/run/rustfs-package-upgrade-was-active"
[[ -f $marker ]]

: > "$PACKAGE_SCRIPT_LOG"
run_script before-install upgrade 1.0.1
run_script after-remove upgrade 1.0.1
[[ -f $marker ]]
run_script after-install configure 1.0.1
[[ ! -e $marker ]]
assert_log 'deb-systemd-invoke restart rustfs.service'

: > "$PACKAGE_SCRIPT_LOG"
touch "$marker"
SYSTEMCTL_ACTIVE_EXIT=1 run_script before-remove upgrade 1.0.1
[[ ! -e $marker ]]
run_script before-install upgrade 1.0.1
run_script after-remove upgrade 1.0.2
run_script after-install configure 1.0.1
assert_log 'systemctl is-active --quiet rustfs'

: > "$PACKAGE_SCRIPT_LOG"
run_script before-install upgrade 1.0.0~rc.5
printf '%s\n' 'Environment=RUSTFS_CONSOLE_ENABLE=false' >> "$unit"
if SYSTEMCTL_RELOAD_EXIT=1 run_script after-install configure 1.0.0~rc.5; then
    echo 'FAIL: failed daemon reload was reported as successful' >&2
    exit 1
fi
[[ -f $unit_state ]]
run_script after-install configure 1.0.0~rc.5
assert_log $'systemctl daemon-reload\nsystemctl daemon-reload\ndeb-systemd-invoke restart rustfs.service'
[[ ! -e $unit_state ]]

: > "$PACKAGE_SCRIPT_LOG"
run_script after-install configure 0~dev.9000.0123456789abcdef
assert_log 'systemctl show -p NeedDaemonReload --value rustfs.service'

: > "$PACKAGE_SCRIPT_LOG"
SYSTEMCTL_NEED_RELOAD=yes run_script after-install configure 0~dev.9000.0123456789abcdef
assert_log $'systemctl show -p NeedDaemonReload --value rustfs.service\nsystemctl daemon-reload'

: > "$PACKAGE_SCRIPT_LOG"
run_script before-remove remove
assert_log $'systemctl is-active --quiet rustfs\nsystemctl stop rustfs'

: > "$PACKAGE_SCRIPT_LOG"
touch "$marker"
rm "$unit"
run_script after-remove remove
[[ ! -e $marker ]]
assert_log 'systemctl daemon-reload'

: > "$PACKAGE_SCRIPT_LOG"
touch "$marker"
run_script before-install install
touch "$unit"
run_script after-install configure
[[ ! -e $marker ]]
assert_log 'systemctl daemon-reload'

: > "$PACKAGE_SCRIPT_LOG"
run_script rpm-before-upgrade
[[ -f $marker ]]
run_script after-install 2
run_script after-remove 1
run_script rpm-posttrans
[[ ! -e $marker ]]
assert_log $'systemctl is-active --quiet rustfs\nsystemctl restart rustfs'

: > "$PACKAGE_SCRIPT_LOG"
SYSTEMCTL_ACTIVE_EXIT=1 run_script rpm-before-upgrade
[[ ! -e $marker ]]
printf '%s\n' '[Service]' 'ExecStart=/usr/bin/rustfs server' > "$unit"
run_script after-install 2
run_script rpm-posttrans
assert_log $'systemctl is-active --quiet rustfs\nsystemctl daemon-reload'

# Without systemd no hook queues or attempts a restart.
/bin/rmdir "${test_tmp}/run/systemd/system"
: > "$PACKAGE_SCRIPT_LOG"
run_script before-install upgrade 1.0.1
run_script before-remove upgrade 1.0.1
run_script after-install configure 1.0.1
run_script rpm-before-upgrade
run_script after-install 2
run_script rpm-posttrans
[[ ! -e $marker && ! -e $unit_state && ! -s $PACKAGE_SCRIPT_LOG ]]

# Verify single-file permission setup for /etc/default/rustfs without touching /etc/default dir
/bin/mkdir -p "${test_tmp}/etc/default"
: > "${test_tmp}/etc/default/rustfs"
perm_log="${test_tmp}/perms"
: > "$perm_log"
: > "$PACKAGE_SCRIPT_LOG"
PACKAGE_PERM_LOG="$perm_log" run_script after-install configure
grep -Fx "chown root:rustfs ${test_tmp}/etc/default/rustfs" "$perm_log" > /dev/null
grep -Fx "chmod 660 ${test_tmp}/etc/default/rustfs" "$perm_log" > /dev/null

# Symlinked /etc/default/rustfs must not have its target ownership/mode mutated
rm -f "${test_tmp}/etc/default/rustfs"
ln -s /tmp/target "${test_tmp}/etc/default/rustfs"
: > "$perm_log"
: > "$PACKAGE_SCRIPT_LOG"
PACKAGE_PERM_LOG="$perm_log" run_script after-install configure
if grep -Fq "chmod 660" "$perm_log"; then
  echo "FAIL: after-install mutated symlinked /etc/default/rustfs" >&2
  exit 1
fi

echo "PASS package service script contract"
