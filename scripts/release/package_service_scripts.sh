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
BEGIN {
    MAX_PATHS = 256
    budget = MAX_PATHS
}
function normalize_path(path) {
    while (length(path) > 1 && substr(path, length(path), 1) == "/") {
        path = substr(path, 1, length(path) - 1)
    }
    return path
}
function has_forbidden_chars(path) {
    if (path ~ /[[:space:]]/ || path ~ /[\001-\037\177]/) return 1
    if (path ~ /["\\$%]/) return 1
    if (index(path, "\047") > 0) return 1
    return 0
}
function template_safe(path,    n, parts, i, comp) {
    if (path == "" || substr(path, 1, 1) != "/") return 0
    if (has_forbidden_chars(path)) return 0
    if (path !~ /^[A-Za-z0-9._+@:={}\/-]+$/) return 0
    if (range_plan(path) == 0) return 0
    n = split(path, parts, "/")
    for (i = 2; i <= n; i++) {
        comp = parts[i]
        if (comp == ".." || comp == ".") return 0
    }
    return 1
}
function safe_path(path,    n, parts, i, comp) {
    path = normalize_path(path)
    if (path == "" || path == "/") return 0
    if (substr(path, 1, 1) != "/") return 0
    if (has_forbidden_chars(path)) return 0
    if (path !~ /^[A-Za-z0-9._+@:=\/-]+$/) return 0
    n = split(path, parts, "/")
    for (i = 2; i <= n; i++) {
        comp = parts[i]
        if (comp == ".." || comp == ".") return 0
    }
    return 1
}
function pad_width(first, last) {
    if ((first ~ /^0[0-9]+$/) || (last ~ /^0[0-9]+$/)) {
        return length(first) > length(last) ? length(first) : length(last)
    }
    return 0
}
function format_number(n, width,    s) {
    s = n ""
    while (width > 0 && length(s) < width) {
        s = "0" s
    }
    return s
}
function range_plan(path,    i, n, ch, start, body, parts, first, last, a, b, cnt, total) {
    n = length(path)
    total = 1
    start = 0
    for (i = 1; i <= n; i++) {
        ch = substr(path, i, 1)
        if (ch == "{") {
            if (start != 0) return 0
            start = i
        } else if (ch == "}") {
            if (start == 0) return 0
            body = substr(path, start + 1, i - start - 1)
            if (split(body, parts, /\.\.\./) != 2) return 0
            first = parts[1]
            last = parts[2]
            if (first !~ /^[0-9]+$/ || last !~ /^[0-9]+$/) return 0
            if (length(first) > 6 || length(last) > 6) return 0
            a = first + 0
            b = last + 0
            cnt = (a <= b) ? (b - a + 1) : (a - b + 1)
            if (cnt < 1 || cnt > MAX_PATHS) return 0
            total *= cnt
            if (total > MAX_PATHS) return 0
            start = 0
        }
    }
    if (start != 0) return 0
    return total
}
function build_paths(tok,    rstart, rlen, pre, mid, rest, parts, first, last, a, b, width, i) {
    if (build_overflow) return
    if (tmp_n >= budget) {
        build_overflow = 1
        return
    }
    if (!match(tok, /\{[^{}]+\.\.\.[^{}]+\}/)) {
        tmp_paths[++tmp_n] = tok
        return
    }
    rstart = RSTART
    rlen = RLENGTH
    pre = substr(tok, 1, rstart - 1)
    mid = substr(tok, rstart + 1, rlen - 2)
    rest = substr(tok, rstart + rlen)
    if (split(mid, parts, /\.\.\./) != 2) {
        tmp_paths[++tmp_n] = tok
        return
    }
    first = parts[1]
    last = parts[2]
    a = first + 0
    b = last + 0
    width = pad_width(first, last)
    if (a <= b) {
        for (i = a; i <= b && !build_overflow; i++) build_paths(pre format_number(i, width) rest)
    } else {
        for (i = a; i >= b && !build_overflow; i--) build_paths(pre format_number(i, width) rest)
    }
}
function emit_token(token, is_url,    path, slash, count, k, ok, p) {
    path = token
    if (is_url) {
        sub(/^https?:\/\//, "", path)
        slash = index(path, "/")
        if (slash == 0) return 0
        path = substr(path, slash)
    }
    if (!template_safe(path)) return 0
    count = range_plan(path)
    if (count <= 0 || count > budget) return 0
    tmp_n = 0
    build_overflow = 0
    build_paths(path)
    if (build_overflow || tmp_n == 0 || tmp_n > budget || tmp_n != count) return 0
    ok = 1
    for (k = 1; k <= tmp_n; k++) {
        p = normalize_path(tmp_paths[k])
        if (!safe_path(p)) {
            ok = 0
            break
        }
        tmp_paths[k] = p
    }
    if (!ok) return 0
    for (k = 1; k <= tmp_n; k++) print tmp_paths[k]
    budget -= tmp_n
    return 1
}
{
    raw = $0
    sub(/\r$/, "", raw)
    line = raw
    sub(/^[[:space:]]+/, "", line)
    if (line == "" || line ~ /^[#;]/) next
    if (line ~ /^RUSTFS_VOLUMES[[:space:]]*=/) kind = "volumes"
    else if (line ~ /^RUSTFS_TARGET_STORE_DIR[[:space:]]*=/) kind = "path"
    else if (line ~ /^RUSTFS_OBS_LOG_DIRECTORY[[:space:]]*=/) kind = "path"
    else if (line ~ /^RUSTFS_KMS_KEY_DIR[[:space:]]*=/) kind = "path"
    else if (line ~ /^RUSTFS_[A-Z0-9_]*_QUEUE_DIR(_[A-Z0-9_]+)?[[:space:]]*=/) kind = "path"
    else next
    eq = index(line, "=")
    value = substr(line, eq + 1)
    sub(/^[[:space:]]+/, "", value)
    sub(/[[:space:]]+$/, "", value)
    if (value == "") next
    first_char = substr(value, 1, 1)
    if (first_char == "\"" || first_char == "\047") {
        if (length(value) < 2 || substr(value, length(value), 1) != first_char) next
        value = substr(value, 2, length(value) - 2)
        if (index(value, first_char) > 0) next
    } else if (value ~ /["\047]/) {
        next
    }
    if (kind == "volumes") {
        count = split(value, tokens, /[[:space:]]+/)
        for (j = 1; j <= count; j++) {
            token = tokens[j]
            if (token == "") continue
            if (token ~ /^https?:\/\//) {
                emit_token(token, 1)
            } else if (substr(token, 1, 1) == "/") {
                emit_token(token, 0)
            }
        }
    } else {
        emit_token(value, 0)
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
    if [ ! -L "$dropin_dir" ] && { [ ! -e "$dropin_dir" ] || [ -d "$dropin_dir" ]; } && [ ! -L "$dropin_file" ]; then
        mkdir -p "$dropin_dir"
        dropin_tmp=$(mktemp "${dropin_dir}/.10-rustfs-package-paths.conf.XXXXXX")
        chmod 0644 "$dropin_tmp"
        {
            printf '%s\n' "$dropin_marker"
            printf '[Service]\n'
            printf 'ReadWritePaths=%s\n' "${write_paths# }"
        } > "$dropin_tmp"
        mv -f "$dropin_tmp" "$dropin_file"
    fi
elif [ -f "$dropin_file" ] && [ ! -L "$dropin_file" ] && [ ! -L "$dropin_dir" ] && grep -Fq "$dropin_marker" "$dropin_file"; then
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
dropin_dir=/etc/systemd/system/rustfs.service.d
dropin_file=$dropin_dir/10-rustfs-package-paths.conf
dropin_marker='# Managed by rustfs package postinst for existing configuration paths.'
case "${1:-}" in
    0|remove|purge)
        if [ -f "$dropin_file" ] && [ ! -L "$dropin_file" ] && [ ! -L "$dropin_dir" ] && grep -Fq "$dropin_marker" "$dropin_file"; then
            rm -f "$dropin_file"
        fi
        ;;
esac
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
