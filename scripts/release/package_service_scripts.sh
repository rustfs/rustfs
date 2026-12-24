#!/usr/bin/env bash

set -euo pipefail

case ${1:-} in
  after-install)
    cat <<'SCRIPT'
#!/bin/sh
set -e
if ! getent passwd rustfs > /dev/null 2>&1; then
    useradd -r -s /bin/false -d /opt/rustfs rustfs
fi
mkdir -p /opt/rustfs /data/rustfs /var/log/rustfs /var/lib/rustfs
chown rustfs:rustfs /opt/rustfs /data/rustfs /var/log/rustfs /var/lib/rustfs
if [ -f /etc/default/rustfs ] && [ ! -L /etc/default/rustfs ]; then
    chown root:rustfs /etc/default/rustfs
    chmod 660 /etc/default/rustfs
fi
dropin_dir=/etc/systemd/system/rustfs.service.d
dropin_file=$dropin_dir/10-rustfs-package-paths.conf
dropin_marker='# Managed by rustfs package postinst for existing configuration paths.'
if [ -f /etc/default/rustfs ] && [ ! -L /etc/default/rustfs ]; then
configured_paths=$(awk '
function expand(tok,    rstart, rlen, pre, mid, rest, parts, first, last, i, a, b) {
    if (!match(tok, /\{[^{}]+\.\.\.[^{}]+\}/)) {
        print tok
        return
    }
    rstart = RSTART
    rlen = RLENGTH
    pre = substr(tok, 1, rstart - 1)
    mid = substr(tok, rstart + 1, rlen - 2)
    rest = substr(tok, rstart + rlen)
    if (split(mid, parts, /\.\.\./) != 2) {
        print tok
        return
    }
    first = parts[1]
    last = parts[2]
    if (first !~ /^[0-9]+$/ || last !~ /^[0-9]+$/) {
        print tok
        return
    }
    a = first + 0
    b = last + 0
    if (a <= b) {
        for (i = a; i <= b; i++) expand(pre i rest)
    } else {
        for (i = a; i >= b; i--) expand(pre i rest)
    }
}
function add_path(path) {
    if (path == "" || path == "/" || path ~ /\$/ || path ~ /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\// || substr(path, 1, 1) != "/") return
    sub(/\/+$/, "", path)
    if (path != "") print path
}
/^[[:space:]]*#/ || /^[[:space:]]*$/ { next }
{
    line = $0
    sub(/^[[:space:]]+/, "", line)
    if (line ~ /^RUSTFS_VOLUMES[[:space:]]*=/) kind = "volumes"
    else if (line ~ /^RUSTFS_TARGET_STORE_DIR[[:space:]]*=/) kind = "path"
    else if (line ~ /^RUSTFS_[A-Z0-9_]*_QUEUE_DIR[[:space:]]*=/) kind = "path"
    else if (line ~ /^RUSTFS_OBS_LOG_DIRECTORY[[:space:]]*=/) kind = "path"
    else next
    sub(/^[^=]*=/, "", line)
    sub(/^[[:space:]]+/, "", line)
    sub(/[[:space:]]+$/, "", line)
    if (length(line) >= 2) {
        first_char = substr(line, 1, 1)
        if ((first_char == "\"" || first_char == "\047") && substr(line, length(line), 1) == first_char) {
            line = substr(line, 2, length(line) - 2)
        }
    }
    if (kind == "volumes") {
        count = split(line, tokens, /[[:space:]]+/)
        for (j = 1; j <= count; j++) {
            token = tokens[j]
            if (token == "" || token ~ /\$/ || token ~ /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\// || substr(token, 1, 1) != "/") continue
            expand(token)
        }
    } else {
        add_path(line)
    }
}' /etc/default/rustfs 2>/dev/null | sort -u || true)
if [ -n "$configured_paths" ]; then
    write_paths=
    while IFS= read -r path; do
        [ -n "$path" ] || continue
        write_paths="$write_paths -$path"
    done <<EOF
$configured_paths
EOF
    mkdir -p "$dropin_dir"
    dropin_tmp="${dropin_file}.tmp.$$"
    {
        printf '%s\n' "$dropin_marker"
        printf 'ReadWritePaths=%s\n' "${write_paths# }"
    } > "$dropin_tmp"
    mv "$dropin_tmp" "$dropin_file"
elif [ -f "$dropin_file" ] && grep -Fq "$dropin_marker" "$dropin_file"; then
    rm -f "$dropin_file"
fi
fi
if [ -d /run/systemd/system ]; then
    systemctl daemon-reload
    if [ "${1:-}" = configure ]; then
        marker=/run/rustfs-package-upgrade-was-active
        if [ -z "${2:-}" ]; then
            rm -f "$marker"
        else
            # Versions published before this fix had no upgrade-aware prerm:
            # the old prerm stopped the service and left no marker, so the
            # marker check below cannot see it. Fall back to restarting for
            # upgrades from those versions. NOTE: these are dpkg control-file
            # versions - package_versions.sh maps the SemVer prerelease "-"
            # to "~", so 1.0.0-rc.5 was published as 1.0.0~rc.5. Drop this list once
            # upgrades from <= 1.0.0 no longer need support.
            case $2 in
                1.0.0|1.0.0~rc.[1-6]|1.0.0~rc.[1-6]~preview.*) legacy_upgrade=true ;;
                *) legacy_upgrade=false ;;
            esac
            if [ -f "$marker" ] || [ "$legacy_upgrade" = true ]; then
                rm -f "$marker"
                if command -v deb-systemd-invoke > /dev/null 2>&1; then
                    deb-systemd-invoke restart rustfs.service
                else
                    systemctl restart rustfs.service
                fi
            fi
        fi
    fi
fi
SCRIPT
    ;;
  before-remove)
    cat <<'SCRIPT'
#!/bin/sh
set -e
case ${1:-} in
    upgrade)
        marker=/run/rustfs-package-upgrade-was-active
        rm -f "$marker"
        if [ -d /run/systemd/system ] && systemctl is-active --quiet rustfs; then
            touch "$marker"
        fi
        exit 0
        ;;
    0|remove|deconfigure) ;;
    *) exit 0 ;;
esac
if [ -d /run/systemd/system ] && systemctl is-active --quiet rustfs; then
    systemctl stop rustfs
fi
SCRIPT
    ;;
  after-remove)
    cat <<'SCRIPT'
#!/bin/sh
set -e
if [ -d /run/systemd/system ]; then
    systemctl daemon-reload
fi
if [ "${1:-}" != upgrade ]; then
    rm -f /run/rustfs-package-upgrade-was-active
fi
SCRIPT
    ;;
  rpm-before-install)
    cat <<'SCRIPT'
#!/bin/sh
set -e
rm -f /run/rustfs-package-upgrade-was-active
SCRIPT
    ;;
  rpm-before-upgrade)
    cat <<'SCRIPT'
#!/bin/sh
set -e
marker=/run/rustfs-package-upgrade-was-active
rm -f "$marker"
if [ -d /run/systemd/system ] && systemctl is-active --quiet rustfs; then
    touch "$marker"
fi
SCRIPT
    ;;
  rpm-posttrans)
    cat <<'SCRIPT'
#!/bin/sh
set -e
marker=/run/rustfs-package-upgrade-was-active
if [ -f "$marker" ]; then
    rm -f "$marker"
    systemctl restart rustfs
fi
SCRIPT
    ;;
  *)
    echo "usage: $0 {after-install|before-remove|after-remove|rpm-before-install|rpm-before-upgrade|rpm-posttrans}" >&2
    exit 2
    ;;
esac
