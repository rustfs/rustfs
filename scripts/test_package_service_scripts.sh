#!/usr/bin/env bash

set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
generator="${repo_root}/scripts/release/package_service_scripts.sh"
test_tmp=$(mktemp -d)
trap 'rm -rf "$test_tmp"' EXIT

mkdir -p "${test_tmp}/bin"
mkdir -p "${test_tmp}/run/systemd/system"
mkdir -p "${test_tmp}/etc/systemd/system/rustfs.service.d"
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
      -e "s#/etc/systemd/system/rustfs.service.d#${test_tmp}/etc/systemd/system/rustfs.service.d#g" \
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

: > "$PACKAGE_SCRIPT_LOG"
run_script before-remove upgrade 1.0.0
assert_log 'systemctl is-active --quiet rustfs'
marker="${test_tmp}/run/rustfs-package-upgrade-was-active"
[[ -f $marker ]]

: > "$PACKAGE_SCRIPT_LOG"
run_script after-remove upgrade 1.0.1
[[ -f $marker ]]
run_script after-install configure 1.0.1
[[ ! -e $marker ]]
assert_log $'systemctl daemon-reload\nsystemctl daemon-reload\ndeb-systemd-invoke restart rustfs.service'

: > "$PACKAGE_SCRIPT_LOG"
touch "$marker"
SYSTEMCTL_ACTIVE_EXIT=1 run_script before-remove upgrade 1.0.1
[[ ! -e $marker ]]
run_script after-remove upgrade 1.0.2
run_script after-install configure 1.0.1
assert_log $'systemctl is-active --quiet rustfs\nsystemctl daemon-reload\nsystemctl daemon-reload'

: > "$PACKAGE_SCRIPT_LOG"
run_script after-install configure 1.0.0~rc.5
assert_log $'systemctl daemon-reload\ndeb-systemd-invoke restart rustfs.service'

: > "$PACKAGE_SCRIPT_LOG"
run_script after-install configure 0~dev.9000.0123456789abcdef
assert_log 'systemctl daemon-reload'

: > "$PACKAGE_SCRIPT_LOG"
run_script before-remove remove
assert_log $'systemctl is-active --quiet rustfs\nsystemctl stop rustfs'

: > "$PACKAGE_SCRIPT_LOG"
touch "$marker"
run_script after-remove remove
[[ ! -e $marker ]]
assert_log 'systemctl daemon-reload'

: > "$PACKAGE_SCRIPT_LOG"
touch "$marker"
run_script after-install configure
[[ ! -e $marker ]]
assert_log 'systemctl daemon-reload'

: > "$PACKAGE_SCRIPT_LOG"
run_script rpm-before-upgrade
[[ -f $marker ]]
run_script rpm-posttrans
[[ ! -e $marker ]]
assert_log $'systemctl is-active --quiet rustfs\nsystemctl restart rustfs'

: > "$PACKAGE_SCRIPT_LOG"
SYSTEMCTL_ACTIVE_EXIT=1 run_script rpm-before-upgrade
[[ ! -e $marker ]]
run_script rpm-posttrans
assert_log 'systemctl is-active --quiet rustfs'

# Verify single-file permission setup for /etc/default/rustfs without touching /etc/default dir
/bin/mkdir -p "${test_tmp}/etc/default"
: > "${test_tmp}/etc/default/rustfs"
perm_log="${test_tmp}/perms"
: > "$perm_log"
: > "$PACKAGE_SCRIPT_LOG"
PACKAGE_PERM_LOG="$perm_log" run_script after-install configure
grep -Fx "chown root:rustfs ${test_tmp}/etc/default/rustfs" "$perm_log" > /dev/null
grep -Fx "chmod 660 ${test_tmp}/etc/default/rustfs" "$perm_log" > /dev/null
dropin_file="${test_tmp}/etc/systemd/system/rustfs.service.d/10-rustfs-package-paths.conf"
[[ ! -e $dropin_file ]]

# Existing custom volume, state, queue, and log paths must stay writable after an upgrade.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_ACCESS_KEY=upgrade-key
RUSTFS_VOLUMES="/mnt/disk{01...04}/rustfs /srv/rustfs-drive http://node{1...4}:9000/mounts/disk{1...4}"
RUSTFS_TARGET_STORE_DIR=/srv/rustfs-state
RUSTFS_NOTIFY_WEBHOOK_QUEUE_DIR=/srv/notify-webhook
RUSTFS_NOTIFY_WEBHOOK_QUEUE_DIR_PRIMARY=/srv/notify-webhook-primary
RUSTFS_AUDIT_WEBHOOK_QUEUE_DIR_PRIMARY=/srv/audit-webhook-primary
RUSTFS_KMS_KEY_DIR=/srv/kms-keys
RUSTFS_OBS_LOG_DIRECTORY=/srv/rustfs-logs
ENVEOF
: > "$PACKAGE_SCRIPT_LOG"
run_script after-install configure 1.0.0
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/mnt/disk01/rustfs
ReadWritePaths=-/mnt/disk02/rustfs
ReadWritePaths=-/mnt/disk03/rustfs
ReadWritePaths=-/mnt/disk04/rustfs
ReadWritePaths=-/mounts/disk1
ReadWritePaths=-/mounts/disk2
ReadWritePaths=-/mounts/disk3
ReadWritePaths=-/mounts/disk4
ReadWritePaths=-/srv/audit-webhook-primary
ReadWritePaths=-/srv/kms-keys
ReadWritePaths=-/srv/notify-webhook
ReadWritePaths=-/srv/notify-webhook-primary
ReadWritePaths=-/srv/rustfs-drive
ReadWritePaths=-/srv/rustfs-logs
ReadWritePaths=-/srv/rustfs-state
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"
grep -Fxq '[Service]' "$dropin_file"

# systemd-analyze verify must accept the generated drop-in; without [Service],
# ReadWritePaths would be assigned outside a section and verification would fail.
if command -v systemd-analyze >/dev/null 2>&1; then
  verify_root="${test_tmp}/verify-units"
  /bin/mkdir -p "${verify_root}/rustfs-verify.service.d"
  cp "$dropin_file" "${verify_root}/rustfs-verify.service.d/10-rustfs-package-paths.conf"
  cat > "${verify_root}/rustfs-verify.service" <<'UNIT'
[Unit]
Description=rustfs package drop-in verification

[Service]
ExecStart=/bin/true

[Install]
WantedBy=multi-user.target
UNIT
  if ! SYSTEMD_UNIT_PATH="${verify_root}:" systemd-analyze verify rustfs-verify.service > "${test_tmp}/verify.log" 2>&1; then
    cat "${test_tmp}/verify.log" >&2
    echo "FAIL: systemd-analyze verify rejected generated drop-in" >&2
    exit 1
  fi
fi

# Upgrades and aborted/failed upgrades preserve the managed drop-in; remove/purge delete it.
for arg in upgrade abort-upgrade failed-upgrade; do
  : > "$PACKAGE_SCRIPT_LOG"
  run_script after-remove "$arg" 1.0.1
  [[ -f $dropin_file ]]
  assert_log 'systemctl daemon-reload'
done
: > "$PACKAGE_SCRIPT_LOG"
run_script after-remove remove
[[ ! -e $dropin_file ]]
assert_log 'systemctl daemon-reload'

# Recreate the drop-in before checking that purge removes it.
: > "$PACKAGE_SCRIPT_LOG"
run_script after-install configure 1.0.1
[[ -f $dropin_file ]]
: > "$PACKAGE_SCRIPT_LOG"
run_script after-remove purge
[[ ! -e $dropin_file ]]
assert_log 'systemctl daemon-reload'

# Recreate the drop-in before checking that an unset configuration removes it.
: > "$PACKAGE_SCRIPT_LOG"
run_script after-install configure 1.0.1
[[ -f $dropin_file ]]

# An unset configuration removes only the managed compatibility drop-in.
: > "${test_tmp}/etc/default/rustfs"
run_script after-install configure
[[ ! -e $dropin_file ]]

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

# Unsafe paths must be rejected or safely ignored while zero-padding is preserved.
rm -f "${test_tmp}/etc/default/rustfs"
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/ /srv/../etc /data /data 226/NAMESPACE -/etc http://node{1...4}:9000/mounts/disk{01...04} /mnt/{9{999999...999999}{999999...999999}...9} /mnt/nested/{1{2...3}} /mnt/unbalanced/{1...2"
RUSTFS_TARGET_STORE_DIR=/srv/state /etc
RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs # inline comment
RUSTFS_NOTIFY_WEBHOOK_QUEUE_DIR_PRIMARY=/srv/../escape
RUSTFS_KMS_KEY_DIR=/srv/kms{1...10001}
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/data
ReadWritePaths=-/mounts/disk01
ReadWritePaths=-/mounts/disk02
ReadWritePaths=-/mounts/disk03
ReadWritePaths=-/mounts/disk04
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# EnvironmentFile quoting, continuations, escapes, hex/padded ranges, and MinIO aliases.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/mnt/disk{0a...0f} /mnt/pad{1...04} \
/mnt/zpad{01...04} /mnt/upper{0A...0F} /srv/continued"
RUSTFS_VOLUMES="/srv/word-a" "/srv/word-b"
RUSTFS_VOLUMES=/mnt/escaped\{1...2\}
RUSTFS_TARGET_STORE_DIR="/srv/My State"
RUSTFS_TLS_PUBLISH_DIR=/srv/tls-publish
RUSTFS_KMS_BACKUP_DIR=/srv/kms-backup
RUSTFS_RUNTIME_DIAL9_OUTPUT_DIR=/srv/dial9
MINIO_VOLUMES=/srv/minio-vol
MINIO_AUDIT_WEBHOOK_QUEUE_DIR=/srv/minio-audit
MINIO_NOTIFY_WEBHOOK_QUEUE_DIR=/srv/minio-webhook
MINIO_NOTIFY_MQTT_QUEUE_DIR=/srv/minio-mqtt
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths="-/srv/My State"
ReadWritePaths=-/mnt/disk0a
ReadWritePaths=-/mnt/disk0b
ReadWritePaths=-/mnt/disk0c
ReadWritePaths=-/mnt/disk0d
ReadWritePaths=-/mnt/disk0e
ReadWritePaths=-/mnt/disk0f
ReadWritePaths=-/mnt/escaped1
ReadWritePaths=-/mnt/escaped2
ReadWritePaths=-/mnt/pad1
ReadWritePaths=-/mnt/pad2
ReadWritePaths=-/mnt/pad3
ReadWritePaths=-/mnt/pad4
ReadWritePaths=-/mnt/upper0A
ReadWritePaths=-/mnt/upper0B
ReadWritePaths=-/mnt/upper0C
ReadWritePaths=-/mnt/upper0D
ReadWritePaths=-/mnt/upper0E
ReadWritePaths=-/mnt/upper0F
ReadWritePaths=-/mnt/zpad01
ReadWritePaths=-/mnt/zpad02
ReadWritePaths=-/mnt/zpad03
ReadWritePaths=-/mnt/zpad04
ReadWritePaths=-/srv/continued
ReadWritePaths=-/srv/dial9
ReadWritePaths=-/srv/kms-backup
ReadWritePaths=-/srv/minio-audit
ReadWritePaths=-/srv/minio-mqtt
ReadWritePaths=-/srv/minio-vol
ReadWritePaths=-/srv/minio-webhook
ReadWritePaths=-/srv/tls-publish
ReadWritePaths=-/srv/word-a
ReadWritePaths=-/srv/word-b
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# A 300-drive range exceeds the old 256-path cap but is valid for the server.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_KMS_KEY_DIR=/srv/kms{1...300}
ENVEOF
run_script after-install configure 1.0.1
grep -Fxq -- 'ReadWritePaths=-/srv/kms1' "$dropin_file"
grep -Fxq -- 'ReadWritePaths=-/srv/kms300' "$dropin_file"
[[ $(grep -Ec '^ReadWritePaths=.*/srv/kms[0-9]+$' "$dropin_file") -eq 300 ]]

# Protected system paths and overlong brace-group tokens are rejected; duplicates
# are deduplicated before consuming path budget.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/etc /etc/systemd/system //etc /var /var/tmp /var/tmp/rustfs /usr /home /root /proc /sys /dev /boot /run /var/log/rustfs"
RUSTFS_VOLUMES="http://node1:9000/mnt/shared http://node2:9000/mnt/shared http://node3:9000/mnt/shared"
RUSTFS_TARGET_STORE_DIR=/mnt/{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}
RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/mnt/shared
ReadWritePaths=-/var/log/rustfs
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# A parser failure must preserve the existing drop-in instead of removing it.
driven_before=$(cat "$dropin_file")
/bin/mkdir -p "${test_tmp}/fail-bin"
cat > "${test_tmp}/fail-bin/awk" <<'SCRIPT'
#!/bin/sh
exit 1
SCRIPT
chmod +x "${test_tmp}/fail-bin/awk"
: > "$PACKAGE_SCRIPT_LOG"
PATH="${test_tmp}/fail-bin:${PATH}" run_script after-install configure 1.0.1
[[ "$(cat "$dropin_file")" == "$driven_before" ]]

# Symlinked drop-in files and directories must not be followed or written.
rm -f "$dropin_file"
printf 'keep\n' > "${test_tmp}/dropin-target"
ln -s "${test_tmp}/dropin-target" "$dropin_file"
run_script after-install configure 1.0.1
[[ "$(cat "${test_tmp}/dropin-target")" == "keep" ]]
rm -f "$dropin_file"
mv "${test_tmp}/etc/systemd/system/rustfs.service.d" "${test_tmp}/real-dropin-dir"
ln -s "${test_tmp}/real-dropin-dir" "${test_tmp}/etc/systemd/system/rustfs.service.d"
run_script after-install configure 1.0.1
[[ ! -e "${test_tmp}/real-dropin-dir/10-rustfs-package-paths.conf" ]]

echo "PASS package service script contract"
