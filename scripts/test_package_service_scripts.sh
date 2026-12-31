#!/usr/bin/env bash

set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
generator="${repo_root}/scripts/release/package_service_scripts.sh"
test_tmp=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$test_tmp"' EXIT

mkdir -p "${test_tmp}/bin"
mkdir -p "${test_tmp}/run/systemd/system"
mkdir -p "${test_tmp}/etc/systemd/system/rustfs.service.d" "${test_tmp}/lib/systemd/system" "${test_tmp}/usr/local/bin"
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
    show)
        if [ "${SYSTEMCTL_SHOW_EXIT:-0}" -ne 0 ]; then exit "$SYSTEMCTL_SHOW_EXIT"; fi
        printf '%s\n' "${SYSTEMCTL_NEED_RELOAD:-no}"
        ;;
    daemon-reload) exit "${SYSTEMCTL_RELOAD_EXIT:-0}" ;;
esac
SCRIPT
cat > "${test_tmp}/bin/deb-systemd-invoke" <<'SCRIPT'
#!/bin/sh
printf 'deb-systemd-invoke %s\n' "$*" >> "$PACKAGE_SCRIPT_LOG"
SCRIPT
if [[ $(uname -s) == Darwin ]]; then
  cat > "${test_tmp}/bin/ln" <<'SCRIPT'
#!/bin/sh
if [ "$1" = -T ]; then
    shift
    if [ -d "$2" ]; then exit 1; fi
fi
exec /bin/ln "$@"
SCRIPT
fi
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
/bin/mkdir -p "${test_tmp}/run/systemd/system"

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
RUSTFS_CONFIG_FILE=/srv/rustfs-config/pool.env
ENVEOF
: > "$PACKAGE_SCRIPT_LOG"
run_script before-install upgrade 1.0.0
run_script after-install configure 1.0.0
assert_log $'systemctl daemon-reload\ndeb-systemd-invoke restart rustfs.service'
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
ReadWritePaths=-/srv/rustfs-config/pool.env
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

# An unchanged unit and drop-in require no reload on upgrade.
: > "$PACKAGE_SCRIPT_LOG"
run_script before-install upgrade 1.0.1
run_script after-install configure 1.0.1
[[ ! -s $PACKAGE_SCRIPT_LOG && ! -e $unit_state ]]
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# Upgrades and aborted/failed upgrades preserve the managed drop-in; remove/purge delete it.
for arg in upgrade abort-upgrade failed-upgrade; do
  : > "$PACKAGE_SCRIPT_LOG"
  run_script after-remove "$arg" 1.0.1
  diff -u "${test_tmp}/expected-dropin" "$dropin_file"
  [[ ! -s $PACKAGE_SCRIPT_LOG ]]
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
: > "$PACKAGE_SCRIPT_LOG"
run_script before-install upgrade 1.0.1
if SYSTEMCTL_RELOAD_EXIT=1 run_script after-install configure; then
  echo "FAIL: failed drop-in reload was reported as successful" >&2
  exit 1
fi
[[ ! -e $dropin_file && -f $unit_state ]]
run_script after-install configure
assert_log $'systemctl daemon-reload\nsystemctl daemon-reload'
[[ ! -e $unit_state ]]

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
ReadWritePaths=-/srv/kms{1...10001}
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# EnvironmentFile quoting, continuations, escapes, hex/padded ranges, and MinIO aliases.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/mnt/disk{0a...0f} /mnt/pad{1...04} \
/mnt/zpad{01...04} /mnt/upper{0A...0F} /srv/continued"
RUSTFS_TARGET_STORE_DIR="/srv/My State"
RUSTFS_TLS_PUBLISH_DIR=/srv/tls-publish
RUSTFS_KMS_BACKUP_DIR=/srv/kms-backup
RUSTFS_RUNTIME_DIAL9_OUTPUT_DIR=/srv/dial9
MINIO_AUDIT_WEBHOOK_QUEUE_DIR=/srv/minio-audit
MINIO_NOTIFY_WEBHOOK_QUEUE_DIR=/srv/minio-webhook
MINIO_NOTIFY_MQTT_QUEUE_DIR=/srv/minio-mqtt
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/mnt/disk0a
ReadWritePaths=-/mnt/disk0b
ReadWritePaths=-/mnt/disk0c
ReadWritePaths=-/mnt/disk0d
ReadWritePaths=-/mnt/disk0e
ReadWritePaths=-/mnt/disk0f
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
ReadWritePaths="-/srv/My State"
ReadWritePaths=-/srv/continued
ReadWritePaths=-/srv/dial9
ReadWritePaths=-/srv/kms-backup
ReadWritePaths=-/srv/minio-audit
ReadWritePaths=-/srv/minio-mqtt
ReadWritePaths=-/srv/minio-webhook
ReadWritePaths=-/srv/tls-publish
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# Adjacent quoted volume tokens and escaped range braces remain valid on upgrade.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/srv/word-a" "/srv/word-b"
ENVEOF
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/srv/word-a' "$dropin_file"
grep -Fxq 'ReadWritePaths=-/srv/word-b' "$dropin_file"
printf '%s\n' 'RUSTFS_VOLUMES=/mnt/escaped\{1...2\}' > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/mnt/escaped1' "$dropin_file"
grep -Fxq 'ReadWritePaths=-/mnt/escaped2' "$dropin_file"
printf '%s\n' 'MINIO_VOLUMES=/srv/minio-vol' > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/srv/minio-vol' "$dropin_file"

# Canonical RUSTFS_* keys override the matching MINIO_* aliases, including queue dirs.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
MINIO_VOLUMES=/srv/legacy-vol
RUSTFS_VOLUMES=/srv/new-vol
MINIO_NOTIFY_WEBHOOK_QUEUE_DIR=/srv/legacy-queue
RUSTFS_NOTIFY_WEBHOOK_QUEUE_DIR=/srv/new-queue
MINIO_AUDIT_WEBHOOK_QUEUE_DIR=/srv/legacy-audit
RUSTFS_AUDIT_WEBHOOK_QUEUE_DIR=""
MINIO_NOTIFY_MQTT_QUEUE_DIR=/srv/minio-mqtt
ENVEOF
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/srv/new-vol' "$dropin_file"
grep -Fxq 'ReadWritePaths=-/srv/new-queue' "$dropin_file"
grep -Fxq 'ReadWritePaths=-/srv/minio-mqtt' "$dropin_file"
if grep -Eq '/srv/legacy-vol|/srv/legacy-queue|/srv/legacy-audit' "$dropin_file"; then
  echo "FAIL: after-install retained an overridden MINIO_* alias path" >&2
  exit 1
fi

# Hex range padding follows RustFS: leading-zero starts keep the end width,
# unprefixed starts do not gain a leading zero, and letter case follows the range.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/srv/h{0a...0f} /srv/H{0A...0F} /srv/l{f...1a} /srv/u{F...1A} /srv/p{0a...10}"
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/srv/H0A
ReadWritePaths=-/srv/H0B
ReadWritePaths=-/srv/H0C
ReadWritePaths=-/srv/H0D
ReadWritePaths=-/srv/H0E
ReadWritePaths=-/srv/H0F
ReadWritePaths=-/srv/h0a
ReadWritePaths=-/srv/h0b
ReadWritePaths=-/srv/h0c
ReadWritePaths=-/srv/h0d
ReadWritePaths=-/srv/h0e
ReadWritePaths=-/srv/h0f
ReadWritePaths=-/srv/l10
ReadWritePaths=-/srv/l11
ReadWritePaths=-/srv/l12
ReadWritePaths=-/srv/l13
ReadWritePaths=-/srv/l14
ReadWritePaths=-/srv/l15
ReadWritePaths=-/srv/l16
ReadWritePaths=-/srv/l17
ReadWritePaths=-/srv/l18
ReadWritePaths=-/srv/l19
ReadWritePaths=-/srv/l1a
ReadWritePaths=-/srv/lf
ReadWritePaths=-/srv/p0a
ReadWritePaths=-/srv/p0b
ReadWritePaths=-/srv/p0c
ReadWritePaths=-/srv/p0d
ReadWritePaths=-/srv/p0e
ReadWritePaths=-/srv/p0f
ReadWritePaths=-/srv/p10
ReadWritePaths=-/srv/u10
ReadWritePaths=-/srv/u11
ReadWritePaths=-/srv/u12
ReadWritePaths=-/srv/u13
ReadWritePaths=-/srv/u14
ReadWritePaths=-/srv/u15
ReadWritePaths=-/srv/u16
ReadWritePaths=-/srv/u17
ReadWritePaths=-/srv/u18
ReadWritePaths=-/srv/u19
ReadWritePaths=-/srv/u1A
ReadWritePaths=-/srv/uF
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# A 300-drive range exceeds the old 256-path cap but is valid for the server.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/srv/kms{1...300}"
ENVEOF
run_script after-install configure 1.0.1
grep -Fxq -- 'ReadWritePaths=-/srv/kms1' "$dropin_file"
grep -Fxq -- 'ReadWritePaths=-/srv/kms300' "$dropin_file"
[[ $(grep -Ec '^ReadWritePaths=.*/srv/kms[0-9]+$' "$dropin_file") -eq 300 ]]

# Single-path variables are literal directory names in RustFS; braces must not
# be treated as ranges or rejected.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_KMS_KEY_DIR=/srv/kms{1...300}
RUSTFS_TARGET_STORE_DIR=/srv/data{backup}
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/srv/data{backup}
ReadWritePaths=-/srv/kms{1...300}
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# Protected system paths and overlong brace-group tokens are rejected; duplicates
# are deduplicated before consuming path budget.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/etc /etc/systemd/system //etc /var /var/tmp /var/tmp/rustfs /usr /home /root /proc /sys /dev /boot /run /var/log/rustfs /bin /sbin /lib /lib32 /lib64 /libx32 /var/run /var/lock /tmp /var/lib /var/lib/rustfs /var/log /var/spool /var/cache /var/backups /opt /srv /mnt /media /efi /snap /nix /sysroot /ostree"
RUSTFS_VOLUMES="http://node1:9000/mnt/shared http://node2:9000/mnt/shared http://node3:9000/mnt/shared /mnt/{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}{1...1}"
RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/mnt/shared
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# Paths already covered by the static unit are skipped; only custom paths are emitted.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/data/rustfs /data/rustfs/vol{1...4} /opt/rustfs /opt/rustfs/deploy/data /srv/custom-static"
RUSTFS_TARGET_STORE_DIR=/var/lib/rustfs
RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs
RUSTFS_TLS_PUBLISH_DIR=/etc/default/rustfs
ENVEOF
run_script after-install configure 1.0.1
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/srv/custom-static
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"

# RUSTFS_CONFIG_FILE hot-reload paths must be a single validated non-protected
# file path; protected system paths and multi-token values are skipped.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_CONFIG_FILE=/etc/rustfs/pool.env
RUSTFS_CONFIG_FILE=/srv/a /srv/b
ENVEOF
run_script after-install configure 1.0.1
if [[ -e $dropin_file ]]; then
  echo "FAIL: protected or multi-token RUSTFS_CONFIG_FILE entered the drop-in" >&2
  exit 1
fi

# Overlapping ranges are deduplicated before consuming budget, so the final
# unique paths still fit even when the token expands past the remaining budget.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/srv/a{1...9995} /srv/a{9991...10000}"
ENVEOF
run_script after-install configure 1.0.1
grep -Fxq -- 'ReadWritePaths=-/srv/a9996' "$dropin_file"
grep -Fxq -- 'ReadWritePaths=-/srv/a10000' "$dropin_file"
[[ $(grep -Ec '^ReadWritePaths=.*/srv/a[0-9]+$' "$dropin_file") -eq 10000 ]]

# Repeating the same large range is expanded once and bounded by input/token caps.
{
  i=0
  while [ "$i" -lt 500 ]; do
    printf 'RUSTFS_VOLUMES="/srv/dup{1...9000}"\n'
    i=$((i + 1))
  done
} > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
grep -Fxq -- 'ReadWritePaths=-/srv/dup1' "$dropin_file"
grep -Fxq -- 'ReadWritePaths=-/srv/dup9000' "$dropin_file"
[[ $(grep -Ec '^ReadWritePaths=.*/srv/dup[0-9]+$' "$dropin_file") -eq 9000 ]]

# Oversized lines and tokens are rejected without replacing the live drop-in.
driven_before=$(cat "$dropin_file")
long_line=$(dd if=/dev/zero bs=70000 count=1 2>/dev/null | tr '\0' x)
printf 'RUSTFS_VOLUMES=/%s\n' "$long_line" > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
[[ "$(cat "$dropin_file")" == "$driven_before" ]]
long_token=$(dd if=/dev/zero bs=5000 count=1 2>/dev/null | tr '\0' x)
printf 'RUSTFS_TARGET_STORE_DIR=/srv/%s\n' "$long_token" > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
[[ "$(cat "$dropin_file")" == "$driven_before" ]]

# Accept exactly 1 MiB, then preserve that drop-in when the bounded read
# truncates a CRLF or multibyte configuration.
LC_ALL=C awk 'BEGIN {
  printf "RUSTFS_VOLUMES=/srv/boundary\n"
  printf "#%992s\r\n", ""
  for (i = 1; i < 1024; i++) printf "#%1021s\r\n", ""
}' > "${test_tmp}/etc/default/rustfs"
test "$(wc -c < "${test_tmp}/etc/default/rustfs")" -eq 1048576
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/srv/boundary' "$dropin_file"
cp "$dropin_file" "${test_tmp}/boundary-dropin"
for format in crlf utf8; do
  LC_ALL=C awk -v format="$format" 'BEGIN {
    for (i = 0; i < 1024; i++) {
      if (format == "crlf") printf "#%1021s\r\n", ""
      else printf "#\303\251%1020s\n", ""
    }
    print "RUSTFS_VOLUMES=/srv/other"
  }' > "${test_tmp}/etc/default/rustfs"
  run_script after-install configure 1.0.1
  cmp "${test_tmp}/boundary-dropin" "$dropin_file"
done

# Embedded newlines and backslash continuations share a single logical-line budget.
awk 'BEGIN {
  print "RUSTFS_VOLUMES=/srv/partial"
  printf "UNUSED=\""
  for (i = 0; i < 33; i++) print ""
  print "\""
}' > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
cmp "${test_tmp}/boundary-dropin" "$dropin_file"

# Symlink components are rejected while unrelated safe paths remain writable.
/bin/mkdir -p "${test_tmp}/sandbox/base/safe"
ln -s /etc "${test_tmp}/sandbox/base/escape"
cat > "${test_tmp}/etc/default/rustfs" <<ENVEOF
RUSTFS_VOLUMES="${test_tmp}/sandbox/base/escape ${test_tmp}/sandbox/base/escape/sub ${test_tmp}/sandbox/base/safe /srv/symlink-safe"
ENVEOF
run_script after-install configure 1.0.1
grep -Fxq -- 'ReadWritePaths=-/srv/symlink-safe' "$dropin_file"
if grep -Fq "sandbox/base/escape" "$dropin_file"; then
  echo "FAIL: symlinked configured path escaped into the drop-in" >&2
  exit 1
fi
if grep -Fq "sandbox/base/safe" "$dropin_file"; then
  echo "FAIL: path under a non-root-owned or writable ancestor entered the drop-in" >&2
  exit 1
fi
helper_script="${test_tmp}/path_has_symlink_component.sh"
sed -n '/^path_has_symlink_component()/,/^}/p' "${test_tmp}/after-install" > "$helper_script"
if ! sh -c '. "$1"; path_has_symlink_component "$2"' _ "$helper_script" "${test_tmp}/sandbox/base/escape"; then
  echo "FAIL: path_has_symlink_component missed a symlink component" >&2
  exit 1
fi
if sh -c '. "$1"; path_has_symlink_component "$2"' _ "$helper_script" "/mnt/root-owned-safe-path"; then
  echo "FAIL: path_has_symlink_component rejected a path below root-owned ancestors" >&2
  exit 1
fi
if ! sh -c '. "$1"; path_has_symlink_component "$2"' _ "$helper_script" "${test_tmp}/sandbox/base/safe"; then
  echo "FAIL: path_has_symlink_component accepted a path below a writable or non-root ancestor" >&2
  exit 1
fi


# Writable leaf directories below root-owned safe ancestors remain writable;
# writable strict ancestors and symlink leaves are rejected, and the leaf is not cached.
mock_stat_dir="${test_tmp}/stat-mock"
/bin/mkdir -p "$mock_stat_dir" "${test_tmp}/sandbox/root-owned/leaf-volume" "${test_tmp}/sandbox/root-owned/writable-parent/leaf-volume" "${test_tmp}/sandbox/root-owned/cached-leaf"
cat > "$mock_stat_dir/stat" <<'SCRIPT'
#!/bin/sh
for arg in "$@"; do path=$arg; done
case "$path" in
    */leaf-volume|*/writable-parent) printf '1000 770\n' ;;
    *) printf '0 755\n' ;;
esac
SCRIPT
/bin/chmod +x "$mock_stat_dir/stat"
leaf_path="${test_tmp}/sandbox/root-owned/leaf-volume"
if env PATH="$mock_stat_dir:/usr/bin:/bin:/usr/sbin:/sbin" /bin/sh -c '. "$1"; path_has_symlink_component "$2"' _ "$helper_script" "$leaf_path"; then
  echo "FAIL: writable leaf volume was rejected under root-owned ancestors" >&2
  exit 1
fi
if ! env PATH="$mock_stat_dir:/usr/bin:/bin:/usr/sbin:/sbin" /bin/sh -c '. "$1"; path_has_symlink_component "$2"' _ "$helper_script" "${test_tmp}/sandbox/root-owned/writable-parent/leaf-volume"; then
  echo "FAIL: writable strict ancestor was accepted" >&2
  exit 1
fi
leaf_cache="${test_tmp}/leaf-cache"
/bin/mkdir -p "$leaf_cache"
cached_leaf="${test_tmp}/sandbox/root-owned/cached-leaf"
if env PATH="$mock_stat_dir:/usr/bin:/bin:/usr/sbin:/sbin" /bin/sh -c '. "$1"; path_check_cache=$3; path_has_symlink_component "$2"' _ "$helper_script" "$cached_leaf" "$leaf_cache"; then
  echo "FAIL: cached leaf path was rejected before symlink check" >&2
  exit 1
fi
if [ -e "${leaf_cache}${cached_leaf}" ]; then
  echo "FAIL: path_has_symlink_component cached the leaf component" >&2
  exit 1
fi
rm -rf "$cached_leaf"
ln -s /etc "$cached_leaf"
if ! env PATH="$mock_stat_dir:/usr/bin:/bin:/usr/sbin:/sbin" /bin/sh -c '. "$1"; path_check_cache=$3; path_has_symlink_component "$2"' _ "$helper_script" "$cached_leaf" "$leaf_cache"; then
  echo "FAIL: path_has_symlink_component missed a leaf symlink" >&2
  exit 1
fi

# Restore a normal configuration before the parser failure test.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_OBS_LOG_DIRECTORY=/srv/rustfs-logs
ENVEOF
run_script after-install configure 1.0.1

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

# A NUL byte anywhere in the bounded input fails closed and preserves the drop-in.
driven_before=$(cat "$dropin_file")
printf 'RUSTFS_VOLUMES="/e\000tc"\n' > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
[[ "$(cat "$dropin_file")" == "$driven_before" ]]

# A head read failure must preserve the drop-in instead of treating config as empty.
driven_before=$(cat "$dropin_file")
/bin/mkdir -p "${test_tmp}/fail-head-bin"
cat > "${test_tmp}/fail-head-bin/head" <<'SCRIPT'
#!/bin/sh
printf 'RUSTFS_OBS_LOG_DIRECTORY=/srv/partial\n'
exit 1
SCRIPT
/bin/chmod +x "${test_tmp}/fail-head-bin/head"
PATH="${test_tmp}/fail-head-bin:${PATH}" run_script after-install configure 1.0.1
[[ "$(cat "$dropin_file")" == "$driven_before" ]]

# A failed NUL translation or an incomplete assignment must not publish partial paths.
cat > "${test_tmp}/fail-bin/tr" <<'SCRIPT'
#!/bin/sh
printf 'RUSTFS_OBS_LOG_DIRECTORY=/srv/partial\n'
exit 1
SCRIPT
/bin/chmod +x "${test_tmp}/fail-bin/tr"
rm -f "${test_tmp}/fail-bin/awk"
printf 'RUSTFS_VOLUMES=/srv/volume\n' > "${test_tmp}/etc/default/rustfs"
PATH="${test_tmp}/fail-bin:${PATH}" run_script after-install configure 1.0.1
if [[ "$(cat "$dropin_file")" != "$driven_before" ]]; then
  echo "FAIL: failed input translation replaced the live drop-in" >&2
  exit 1
fi
printf 'RUSTFS_TARGET_STORE_DIR="/srv/unfinished\n' >> "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
if [[ "$(cat "$dropin_file")" != "$driven_before" ]]; then
  echo "FAIL: incomplete assignment replaced the live drop-in" >&2
  exit 1
fi

# Backslash and double-quote characters cannot reach ReadWritePaths quoting.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_TARGET_STORE_DIR='/srv/bad"path'
RUSTFS_KMS_KEY_DIR='/srv/bad\path'
ENVEOF
run_script after-install configure 1.0.1
[[ ! -e "$dropin_file" ]]
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_OBS_LOG_DIRECTORY=/srv/rustfs-logs
ENVEOF
run_script after-install configure 1.0.1
[[ -f "$dropin_file" ]]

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

# Refresh a configuration written after installation and then replace stale paths.
rm "${test_tmp}/etc/systemd/system/rustfs.service.d"
mv "${test_tmp}/real-dropin-dir" "${test_tmp}/etc/systemd/system/rustfs.service.d"
cat > "${test_tmp}/bin/id" <<'SCRIPT'
#!/bin/sh
printf '%s\n' "${TEST_ID:-0}"
SCRIPT
/bin/chmod +x "${test_tmp}/bin/id"
cat > "${test_tmp}/bin/flock" <<'SCRIPT'
#!/bin/sh
if [ -n "${TEST_FLOCK_SIGNAL:-}" ]; then
    : > "$TEST_FLOCK_SIGNAL"
fi
if [ "${TEST_FLOCK_FAIL:-0}" -eq 1 ]; then exit 1; fi
if [ -x /usr/bin/flock ]; then exec /usr/bin/flock "$@"; fi
exec python3 -c '
import fcntl
import sys

fcntl.flock(int(sys.argv[-1]), fcntl.LOCK_SH)
' "$@"
SCRIPT
/bin/chmod +x "${test_tmp}/bin/flock"

# Help and invalid arguments must not require privileges or change systemd state.
printf '%s\n' 'RUSTFS_VOLUMES=/srv/argument-test' > "${test_tmp}/etc/default/rustfs"
: > "$PACKAGE_SCRIPT_LOG"
for arg in -h --help; do
  TEST_ID=1000 run_script refresh-paths "$arg" > "${test_tmp}/help"
  grep -Fq 'Usage:' "${test_tmp}/help"
done
for arg in --dry-run --unknown unexpected; do
  status=0
  run_script refresh-paths "$arg" > "${test_tmp}/failure" 2>&1 || status=$?
  if [[ $status -ne 2 ]]; then
    echo "FAIL: refresh accepted invalid argument $arg (status $status)" >&2
    exit 1
  fi
done
status=0
run_script refresh-paths --help extra > "${test_tmp}/failure" 2>&1 || status=$?
[[ $status -eq 2 ]]
[[ ! -e $dropin_file && ! -e $unit_state && ! -s $PACKAGE_SCRIPT_LOG ]]
: > "${test_tmp}/etc/default/rustfs"
run_script after-install configure
[[ ! -e $dropin_file ]]
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES="/data/rustfs{1...4}/mnmd"
ENVEOF
: > "$PACKAGE_SCRIPT_LOG"
run_script refresh-paths
cat > "${test_tmp}/expected-dropin" <<'DROPIN'
# Managed by rustfs package postinst for existing configuration paths.
[Service]
ReadWritePaths=-/data/rustfs1/mnmd
ReadWritePaths=-/data/rustfs2/mnmd
ReadWritePaths=-/data/rustfs3/mnmd
ReadWritePaths=-/data/rustfs4/mnmd
DROPIN
diff -u "${test_tmp}/expected-dropin" "$dropin_file"
assert_log 'systemctl daemon-reload'

# An unchanged refresh must not reload or restart the service.
: > "$PACKAGE_SCRIPT_LOG"
run_script refresh-paths
assert_log 'systemctl show -p NeedDaemonReload --value rustfs.service'
if SYSTEMCTL_SHOW_EXIT=1 run_script refresh-paths; then
  echo "FAIL: refresh ignored a failed systemd state query" >&2
  exit 1
fi

printf '%s\n' 'RUSTFS_VOLUMES=/srv/new-volume' > "${test_tmp}/etc/default/rustfs"
: > "$PACKAGE_SCRIPT_LOG"
run_script refresh-paths
grep -Fxq 'ReadWritePaths=-/srv/new-volume' "$dropin_file"
if grep -Fq '/data/rustfs1/mnmd' "$dropin_file"; then
  echo "FAIL: refresh retained a removed configured volume" >&2
  exit 1
fi
assert_log 'systemctl daemon-reload'

# Refuse unprivileged refreshes and preserve the prior drop-in on parse errors.
cp "$dropin_file" "${test_tmp}/refresh-before"
if TEST_ID=1000 run_script refresh-paths; then
  echo "FAIL: unprivileged refresh succeeded" >&2
  exit 1
fi
printf '%s\n' 'RUSTFS_VOLUMES="/srv/unfinished' > "${test_tmp}/etc/default/rustfs"
if run_script refresh-paths; then
  echo "FAIL: refresh accepted an incomplete configuration" >&2
  exit 1
fi
cmp "${test_tmp}/refresh-before" "$dropin_file"

# An unsafe drop-in location or missing configuration must fail.
rm "$dropin_file"
ln -s "${test_tmp}/dropin-target" "$dropin_file"
if run_script refresh-paths; then
  echo "FAIL: refresh accepted a symlinked drop-in" >&2
  exit 1
fi
[[ "$(cat "${test_tmp}/dropin-target")" == "keep" ]]
rm "$dropin_file"
mv "${test_tmp}/etc/default/rustfs" "${test_tmp}/saved-config"
if run_script refresh-paths; then
  echo "FAIL: refresh accepted a missing configuration" >&2
  exit 1
fi
mv "${test_tmp}/saved-config" "${test_tmp}/etc/default/rustfs"
cp "${test_tmp}/refresh-before" "$dropin_file"

# Failed reloads remain retryable without another configuration change.
printf '%s\n' 'RUSTFS_VOLUMES=/srv/retry-volume' > "${test_tmp}/etc/default/rustfs"
: > "$PACKAGE_SCRIPT_LOG"
if SYSTEMCTL_RELOAD_EXIT=1 run_script refresh-paths; then
  echo "FAIL: refresh ignored a failed systemd reload" >&2
  exit 1
fi
[[ -f $unit_state ]]
run_script refresh-paths
[[ ! -e $unit_state ]]
assert_log $'systemctl daemon-reload\nsystemctl daemon-reload'

# Clearing configured paths removes the managed drop-in.
: > "${test_tmp}/etc/default/rustfs"
: > "$PACKAGE_SCRIPT_LOG"
run_script refresh-paths
[[ ! -e $dropin_file ]]
assert_log 'systemctl daemon-reload'

# A repeated assignment replaces the previously authorized volume.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES=/srv/old-volume
RUSTFS_VOLUMES=/srv/new-volume
ENVEOF
run_script refresh-paths
grep -Fxq 'ReadWritePaths=-/srv/new-volume' "$dropin_file"
if grep -Fq '/srv/old-volume' "$dropin_file"; then
  echo "FAIL: refresh retained a superseded assignment" >&2
  exit 1
fi
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
MINIO_VOLUMES=/srv/legacy-volume
RUSTFS_VOLUMES=/srv/new-volume
ENVEOF
if [[ ! -L /var ]]; then
  printf '%s\n' 'RUSTFS_TARGET_STORE_DIR=/var/lib/rustfs' 'RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs' \
    >> "${test_tmp}/etc/default/rustfs"
fi
run_script refresh-paths
grep -Fxq 'ReadWritePaths=-/srv/new-volume' "$dropin_file"
if grep -Fq '/srv/legacy-volume' "$dropin_file"; then
  echo "FAIL: refresh retained the overridden MINIO_VOLUMES alias" >&2
  exit 1
fi

# Empty canonical values override the legacy alias, matching runtime precedence.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
MINIO_VOLUMES=/srv/legacy-volume
RUSTFS_VOLUMES=""
ENVEOF
run_script refresh-paths
[[ ! -e $dropin_file ]]

# An overridden MINIO queue alias must not grant a path or fail refresh.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
MINIO_NOTIFY_WEBHOOK_QUEUE_DIR=/var/lib/legacy-queue
RUSTFS_NOTIFY_WEBHOOK_QUEUE_DIR=/srv/new-queue
ENVEOF
run_script refresh-paths
grep -Fxq 'ReadWritePaths=-/srv/new-queue' "$dropin_file"
if grep -Fq '/var/lib/legacy-queue' "$dropin_file"; then
  echo "FAIL: refresh retained an overridden MINIO queue alias" >&2
  exit 1
fi
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/srv/new-queue' "$dropin_file"
if grep -Fq '/var/lib/legacy-queue' "$dropin_file"; then
  echo "FAIL: package upgrade retained an overridden MINIO queue alias" >&2
  exit 1
fi

# A later package upgrade must keep the last-assignment drop-in written by refresh.
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
MINIO_VOLUMES=/srv/legacy-volume
RUSTFS_VOLUMES=/srv/new-volume
ENVEOF
run_script refresh-paths
grep -Fxq 'ReadWritePaths=-/srv/new-volume' "$dropin_file"
if grep -Fq '/srv/legacy-volume' "$dropin_file"; then
  echo "FAIL: refresh retained the overridden MINIO_VOLUMES alias" >&2
  exit 1
fi
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/srv/new-volume' "$dropin_file"
if grep -Fq '/srv/legacy-volume' "$dropin_file"; then
  echo "FAIL: package upgrade restored a revoked MINIO_VOLUMES path" >&2
  exit 1
fi
cat > "${test_tmp}/etc/default/rustfs" <<'ENVEOF'
RUSTFS_VOLUMES=/srv/old-volume
RUSTFS_VOLUMES=/srv/new-volume
ENVEOF
run_script refresh-paths
grep -Fxq 'ReadWritePaths=-/srv/new-volume' "$dropin_file"
if grep -Fq '/srv/old-volume' "$dropin_file"; then
  echo "FAIL: refresh retained a superseded assignment" >&2
  exit 1
fi
run_script after-install configure 1.0.1
grep -Fxq 'ReadWritePaths=-/srv/new-volume' "$dropin_file"
if grep -Fq '/srv/old-volume' "$dropin_file"; then
  echo "FAIL: package upgrade restored a superseded assignment" >&2
  exit 1
fi
cp "$dropin_file" "${test_tmp}/refresh-before"
printf '%s\n' 'RUSTFS_VOLUMES="/srv/unfinished' > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
cmp "${test_tmp}/refresh-before" "$dropin_file"
printf '%s\n' 'RUSTFS_VOLUMES=/srv/new-volume' > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1

# Relative volumes resolve under the unit's writable working directory.
printf '%s\n' 'RUSTFS_VOLUMES=/srv/previous-volume' > "${test_tmp}/etc/default/rustfs"
run_script refresh-paths
printf '%s\n' 'RUSTFS_VOLUMES="srv/disk{1...4}"' > "${test_tmp}/etc/default/rustfs"
run_script refresh-paths
[[ ! -e $dropin_file ]]
printf '%s\n' 'RUSTFS_VOLUMES=/srv/new-volume' > "${test_tmp}/etc/default/rustfs"
run_script refresh-paths

# Existing symlinks under the unit's writable working directory must fail closed.
/bin/mkdir -p "${test_tmp}/writable-base/real"
ln -s "${test_tmp}/writable-base/real" "${test_tmp}/writable-base/link"
python3 - "${test_tmp}/refresh-paths" "${test_tmp}/refresh-test-base" "${test_tmp}/writable-base" <<'PYTHON'
from pathlib import Path
import sys

source, target, base = map(Path, sys.argv[1:])
script = source.read_text()
script = script.replace(r"opt\/rustfs", str(base).lstrip("/").replace("/", r"\/"))
script = script.replace("/opt/rustfs", str(base))
target.write_text(script)
target.chmod(0o755)
PYTHON
cp "$dropin_file" "${test_tmp}/refresh-before"
for value in "${test_tmp}/writable-base/link" link link/sub; do
  printf 'RUSTFS_VOLUMES=%s\n' "$value" > "${test_tmp}/etc/default/rustfs"
  : > "$PACKAGE_SCRIPT_LOG"
  if "${test_tmp}/refresh-test-base"; then
    echo "FAIL: refresh accepted a symlink under the writable base: $value" >&2
    exit 1
  fi
  cmp "${test_tmp}/refresh-before" "$dropin_file"
  [[ ! -s $PACKAGE_SCRIPT_LOG ]]
done
printf '%s\n' 'RUSTFS_VOLUMES="./real real{1...2}"' > "${test_tmp}/etc/default/rustfs"
"${test_tmp}/refresh-test-base"
[[ ! -e $dropin_file ]]
printf '%s\n' 'RUSTFS_VOLUMES=/srv/new-volume' > "${test_tmp}/etc/default/rustfs"
run_script refresh-paths

# Unsupported paths must not discard the current managed drop-in.
cp "$dropin_file" "${test_tmp}/refresh-before"
for value in '/var/lib/tenant-disks' '/srv/../etc' 'http://node'; do
  printf 'RUSTFS_VOLUMES=%s\n' "$value" > "${test_tmp}/etc/default/rustfs"
  if run_script refresh-paths; then
    echo "FAIL: refresh accepted an unsupported volume: $value" >&2
    exit 1
  fi
  cmp "${test_tmp}/refresh-before" "$dropin_file"
done
/bin/mkdir -p "${test_tmp}/unsafe-stat-bin"
cat > "${test_tmp}/unsafe-stat-bin/stat" <<'SCRIPT'
#!/bin/sh
for arg in "$@"; do path=$arg; done
if [ "$path" = /opt ]; then
    printf '1000 775\n'
else
    exec /usr/bin/stat "$@"
fi
SCRIPT
/bin/chmod +x "${test_tmp}/unsafe-stat-bin/stat"
printf '%s\n' 'RUSTFS_VOLUMES=/opt/unsafe/volume' > "${test_tmp}/etc/default/rustfs"
if PATH="${test_tmp}/unsafe-stat-bin:${PATH}" run_script refresh-paths; then
  echo "FAIL: refresh accepted a path below an unsafe ancestor" >&2
  exit 1
fi
cmp "${test_tmp}/refresh-before" "$dropin_file"
printf '%s\n' 'RUSTFS_VOLUMES="/data/rustfs/vol{1...4} /opt/rustfs/a"' \
  > "${test_tmp}/etc/default/rustfs"
if [[ ! -L /var ]]; then
  printf '%s\n' 'RUSTFS_TARGET_STORE_DIR=/var/lib/rustfs' 'RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs' \
    >> "${test_tmp}/etc/default/rustfs"
fi
run_script refresh-paths
[[ ! -e $dropin_file ]]
printf '%s\n' 'RUSTFS_VOLUMES=/srv/new-volume' > "${test_tmp}/etc/default/rustfs"
run_script refresh-paths

# A stale transaction marker must not suppress a required daemon reload.
printf '%s\n' 'RUSTFS_VOLUMES=/srv/new-volume' > "${test_tmp}/etc/default/rustfs"
sha256sum "$unit" > "$unit_state"
: > "$PACKAGE_SCRIPT_LOG"
SYSTEMCTL_NEED_RELOAD=yes run_script refresh-paths
assert_log 'systemctl daemon-reload'
sha256sum "$unit" > "$unit_state"
: > "$PACKAGE_SCRIPT_LOG"
if SYSTEMCTL_RELOAD_EXIT=1 run_script refresh-paths; then
  echo "FAIL: refresh ignored a failed reload with a stale marker" >&2
  exit 1
fi
[[ -f $unit_state ]]
run_script refresh-paths
[[ ! -e $unit_state ]]
assert_log $'systemctl daemon-reload\nsystemctl daemon-reload'

# A failed lock leaves the managed drop-in intact.
cp "$dropin_file" "${test_tmp}/refresh-before"
if TEST_FLOCK_FAIL=1 run_script refresh-paths; then
  echo "FAIL: refresh succeeded without acquiring the configuration lock" >&2
  exit 1
fi
cmp "${test_tmp}/refresh-before" "$dropin_file"

# An in-place writer holding flock must finish before the helper snapshots it.
python3 - "${test_tmp}" <<'PYTHON'
import fcntl
import os
from pathlib import Path
import subprocess
import sys
import time

root = Path(sys.argv[1])
config = root / "etc/default/rustfs"
signal = root / "lock-attempted"
with config.open("r+") as writer:
    fcntl.flock(writer, fcntl.LOCK_EX)
    env = dict(os.environ, TEST_FLOCK_SIGNAL=str(signal))
    child = subprocess.Popen([str(root / "refresh-paths")], env=env)
    try:
        deadline = time.monotonic() + 10
        while not signal.exists() and child.poll() is None and time.monotonic() < deadline:
            time.sleep(0.01)
        if not signal.exists() or child.poll() is not None:
            raise RuntimeError("refresh did not wait for the configuration lock")
        writer.seek(0)
        writer.write("RUSTFS_VOLUMES=/srv/locked-new\n")
        writer.truncate()
        writer.flush()
        fcntl.flock(writer, fcntl.LOCK_UN)
        if child.wait(timeout=10) != 0:
            raise RuntimeError("refresh failed after the writer released the lock")
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
dropin = (root / "etc/systemd/system/rustfs.service.d/10-rustfs-package-paths.conf").read_text()
if "ReadWritePaths=-/srv/locked-new\n" not in dropin or "/srv/new-volume" in dropin:
    raise RuntimeError("refresh did not publish the completed writer's configuration")
PYTHON

# The package-owned location must not overwrite an administrator's file.
printf '%s\n' '[Service]' 'Environment=ADMIN_SETTING=preserve' > "$dropin_file"
cp "$dropin_file" "${test_tmp}/unmanaged-before"
if run_script refresh-paths; then
  echo "FAIL: refresh replaced an unmanaged drop-in" >&2
  exit 1
fi
cmp "${test_tmp}/unmanaged-before" "$dropin_file"
run_script after-install configure 1.0.1
cmp "${test_tmp}/unmanaged-before" "$dropin_file"

# A marker anywhere except the first line does not confer ownership.
printf '%s\n' '[Service]' '# Managed by rustfs package postinst for existing configuration paths.' > "$dropin_file"
cp "$dropin_file" "${test_tmp}/unmanaged-before"
sha256sum "$unit" > "$unit_state"
: > "${test_tmp}/etc/default/rustfs"
run_script after-install configure 1.0.1
cmp "${test_tmp}/unmanaged-before" "$dropin_file"
for arg in remove purge 0; do
  sha256sum "$unit" > "$unit_state"
  : > "$PACKAGE_SCRIPT_LOG"
  run_script after-remove "$arg"
  cmp "${test_tmp}/unmanaged-before" "$dropin_file"
  [[ ! -s $PACKAGE_SCRIPT_LOG ]]
done

# An unmanaged file created concurrently at an absent destination is not replaced.
rm "$dropin_file"
printf '%s\n' 'RUSTFS_VOLUMES=/srv/original' > "${test_tmp}/etc/default/rustfs"
/bin/mkdir -p "${test_tmp}/race-ln"
cat > "${test_tmp}/race-ln/ln" <<'SCRIPT'
#!/bin/sh
printf '%s\n' '[Service]' 'Environment=ADMIN_SETTING=concurrent' > "$3"
exit 1
SCRIPT
/bin/chmod +x "${test_tmp}/race-ln/ln"
if PATH="${test_tmp}/race-ln:${PATH}" run_script after-install configure 1.0.1; then
  echo "FAIL: post-install replaced a concurrently created unmanaged drop-in" >&2
  exit 1
fi
grep -Fxq 'Environment=ADMIN_SETTING=concurrent' "$dropin_file"
if compgen -G "${dropin_file%/*}/.10-rustfs-package-paths.conf.*" > /dev/null; then
  echo "FAIL: post-install left a temporary drop-in after a creation race" >&2
  exit 1
fi
rm "$dropin_file"
/bin/mkdir "$dropin_file"
if run_script after-install configure 1.0.1; then
  echo "FAIL: post-install accepted a directory as the drop-in" >&2
  exit 1
fi
[[ -z $(ls -A "$dropin_file") ]]
/bin/rmdir "$dropin_file"

# A failed publication must remove its temporary file and preserve the original.
printf '%s\n' 'RUSTFS_VOLUMES=/srv/original' > "${test_tmp}/etc/default/rustfs"
run_script refresh-paths
cp "$dropin_file" "${test_tmp}/refresh-before"
printf '%s\n' 'RUSTFS_VOLUMES=/srv/replacement' > "${test_tmp}/etc/default/rustfs"
/bin/mkdir -p "${test_tmp}/fail-mv"
printf '%s\n' '#!/bin/sh' 'exit 1' > "${test_tmp}/fail-mv/mv"
/bin/chmod +x "${test_tmp}/fail-mv/mv"
if PATH="${test_tmp}/fail-mv:${PATH}" run_script refresh-paths; then
  echo "FAIL: refresh ignored a failed drop-in publication" >&2
  exit 1
fi
cmp "${test_tmp}/refresh-before" "$dropin_file"
if compgen -G "${dropin_file%/*}/.10-rustfs-package-paths.conf.*" > /dev/null; then
  echo "FAIL: refresh left a temporary drop-in after publication failed" >&2
  exit 1
fi

# Execute the actual workflow generation blocks with old and failing generators.
python3 - "$repo_root" "$test_tmp" <<'PYTHON'
import os
from pathlib import Path
import subprocess
import sys

repo, root = map(Path, sys.argv[1:])
workflows = (
    "nightly-gnu.yml",
    "nightly-rdma.yml",
    "rustfs-validation-package.yml",
)
blocks = []
for name in workflows:
    lines = (repo / ".github/workflows" / name).read_text().splitlines()
    for index, line in enumerate(lines):
        if line.startswith("          helper="):
            end = next(i for i in range(index, len(lines)) if lines[i].strip() == 'rm -f "$helper_error"')
            blocks.append("\n".join(line[10:] for line in lines[index:end + 1]))
if len(blocks) != 4:
    raise RuntimeError(f"expected four workflow helper generation blocks, found {len(blocks)}")

work = root / "workflow-compat"
(work / "scripts/release").mkdir(parents=True)
(work / "pkg/usr/lib/rustfs").mkdir(parents=True)
(work / "tmp-pkg/usr/lib/rustfs").mkdir(parents=True)
generator = work / "scripts/release/package_service_scripts.sh"
env = dict(os.environ, PKG_DIR=str(work / "pkg"), package_dir=str(work / "pkg"))
cases = (
    ("printf '#!/bin/sh\\n'\n", 0, True),
    ("echo 'usage: generator {before-install|after-install|before-remove|after-remove}' >&2\nexit 2\n", 0, False),
    ("echo 'usage: generator {before-install|after-install|refresh-paths|before-remove}' >&2\nexit 2\n", 2, False),
    ("echo 'unexpected generator failure' >&2\nexit 5\n", 5, False),
)
for block in blocks:
    helper = work / ("tmp-pkg/usr/lib/rustfs/refresh-systemd-paths" if "helper=./tmp-pkg/" in block
                     else "pkg/usr/lib/rustfs/refresh-systemd-paths")
    for script, expected, exists in cases:
        generator.write_text("#!/bin/sh\n" + script)
        generator.chmod(0o755)
        result = subprocess.run(["bash", "-c", "set -euo pipefail\n" + block], cwd=work, env=env, capture_output=True)
        if result.returncode != expected or helper.exists() != exists:
            raise RuntimeError(f"workflow helper handling failed: {result.returncode}, expected {expected}: {result.stderr!r}")
        helper.unlink(missing_ok=True)
PYTHON

echo "PASS package service script contract"
