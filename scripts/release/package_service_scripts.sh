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
parse_failed=0
configured_paths=$(awk '
BEGIN {
    MAX_PATHS = 10000
    MAX_RANGES = 8
    MAX_PATH_LEN = 4096
    budget = MAX_PATHS
    pending = ""
    quote = ""
    continuing = 0
}
function normalize_path(path) {
    gsub(/\/+/, "/", path)
    while (length(path) > 1 && substr(path, length(path), 1) == "/") {
        path = substr(path, 1, length(path) - 1)
    }
    return path
}
function is_protected_path(path) {
    if (path == "/var") return 1
    if (path ~ /^\/(usr|home|root|proc|sys|dev|boot|run)(\/|$)/) return 1
    if (path == "/var/tmp" || path ~ /^\/var\/tmp\//) return 1
    if (path ~ /^\/etc(\/|$)/) return 1
    return 0
}
function valid_path(path,    n, parts, i, comp) {
    if (path == "" || path == "/" || substr(path, 1, 1) != "/") return 0
    if (length(path) > MAX_PATH_LEN) return 0
    if (path ~ /[\001-\037\177]/) return 0
    if (path ~ /\/\//) return 0
    if (is_protected_path(path)) return 0
    n = split(path, parts, "/")
    for (i = 2; i <= n; i++) {
        comp = parts[i]
        if (comp == "" || comp == "." || comp == "..") return 0
    }
    return 1
}
function template_safe(path) {
    path = normalize_path(path)
    return valid_path(path) && range_plan(path) > 0
}
function safe_path(path) {
    path = normalize_path(path)
    return valid_path(path)
}
function quote_write_path(path,    i, n, ch, out) {
    if (path ~ /^[A-Za-z0-9._+@:={}\/-]+$/) return "-" path
    out = ""
    n = length(path)
    for (i = 1; i <= n; i++) {
        ch = substr(path, i, 1)
        if (ch == "\\" || ch == "\"") out = out "\\" ch
        else if (ch == "%") out = out "%%"
        else out = out ch
    }
    return "\"-" out "\""
}
function dec_value(s,    i, n, c, value) {
    n = length(s)
    value = 0
    for (i = 1; i <= n; i++) {
        c = substr(s, i, 1)
        if (c !~ /^[0-9]$/) return -1
        value = value * 10 + (c + 0)
    }
    return value
}
function hex_value(s,    i, n, c, digit, value) {
    n = length(s)
    value = 0
    for (i = 1; i <= n; i++) {
        c = substr(s, i, 1)
        if (c ~ /^[0-9]$/) digit = c + 0
        else if (c ~ /^[a-f]$/) digit = index("abcdef", c) + 9
        else if (c ~ /^[A-F]$/) digit = index("ABCDEF", c) + 9
        else return -1
        value = value * 16 + digit
    }
    return value
}
function parse_range(first, last,    hex, upper, a, b, count) {
    if (length(first) == 0 || length(last) == 0) return 0
    if (length(first) > 12 || length(last) > 12) return 0
    if (first ~ /[A-Fa-f]/ || last ~ /[A-Fa-f]/) {
        if (first !~ /^[0-9A-Fa-f]+$/ || last !~ /^[0-9A-Fa-f]+$/) return 0
        a = hex_value(first)
        b = hex_value(last)
        hex = 1
        upper = (first ~ /[A-F]/ || last ~ /[A-F]/)
    } else {
        if (first !~ /^[0-9]+$/ || last !~ /^[0-9]+$/) return 0
        a = dec_value(first)
        b = dec_value(last)
        hex = 0
        upper = 0
    }
    if (a < 0 || b < 0 || a > b) return 0
    count = b - a + 1
    if (count < 1 || count > MAX_PATHS) return 0
    pr_start = a
    pr_end = b
    pr_count = count
    pr_hex = hex
    pr_upper = upper
    if (length(first) > 1 && substr(first, 1, 1) == "0") pr_width = length(last)
    else pr_width = 0
    return 1
}
function to_hex(n,    s, digit) {
    if (n == 0) return "0"
    s = ""
    while (n > 0) {
        digit = n % 16
        s = substr("0123456789abcdef", digit + 1, 1) s
        n = int(n / 16)
    }
    return s
}
function format_value(n, width, hex, upper,    s) {
    if (hex) {
        s = to_hex(n)
        if (upper) s = toupper(s)
    } else {
        s = sprintf("%.0f", n)
    }
    while (length(s) < width) s = "0" s
    return s
}
function range_plan(path,    i, n, ch, start, body, parts, ranges, total) {
    n = length(path)
    total = 1
    start = 0
    ranges = 0
    for (i = 1; i <= n; i++) {
        ch = substr(path, i, 1)
        if (ch == "{") {
            if (start != 0) return 0
            start = i
        } else if (ch == "}") {
            if (start == 0) return 0
            body = substr(path, start + 1, i - start - 1)
            if (split(body, parts, /\.\.\./) != 2) return 0
            if (!parse_range(parts[1], parts[2])) return 0
            ranges++
            if (ranges > MAX_RANGES) return 0
            total *= pr_count
            if (total > MAX_PATHS) return 0
            start = 0
        }
    }
    if (start != 0) return 0
    return total
}
function build_paths(tok,    rstart, rlen, pre, mid, rest, parts, r_start, r_end, r_width, r_hex, r_upper, i) {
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
    if (split(mid, parts, /\.\.\./) != 2 || !parse_range(parts[1], parts[2])) {
        build_overflow = 1
        return
    }
    r_start = pr_start
    r_end = pr_end
    r_width = pr_width
    r_hex = pr_hex
    r_upper = pr_upper
    for (i = r_start; i <= r_end && !build_overflow; i++) {
        build_paths(pre format_value(i, r_width, r_hex, r_upper) rest)
    }
}
function emit_token(token, is_url,    path, slash, count, k, ok, p, new_count, token_seen) {
    if (length(token) > MAX_PATH_LEN) return 0
    path = token
    if (is_url) {
        sub(/^https?:\/\//, "", path)
        slash = index(path, "/")
        if (slash == 0) return 0
        path = substr(path, slash)
    }
    path = normalize_path(path)
    if (!template_safe(path)) return 0
    count = range_plan(path)
    if (count <= 0 || count > MAX_PATHS) return 0
    tmp_n = 0
    build_overflow = 0
    build_paths(path)
    if (build_overflow || tmp_n == 0 || tmp_n > MAX_PATHS || tmp_n != count) return 0
    ok = 1
    new_count = 0
    for (k = 1; k <= tmp_n; k++) {
        p = normalize_path(tmp_paths[k])
        if (!valid_path(p)) {
            ok = 0
            break
        }
        tmp_paths[k] = p
        if (!(p in seen) && !(p in token_seen)) {
            token_seen[p] = 1
            new_count++
        }
    }
    if (!ok || new_count > budget) return 0
    for (k = 1; k <= tmp_n; k++) {
        p = tmp_paths[k]
        if (p in printed) continue
        printed[p] = 1
        print quote_write_path(p)
    }
    for (p in token_seen) seen[p] = 1
    budget -= new_count
    return 1
}
function decode_escape(ch) {
    if (ch == "n") return "\n"
    if (ch == "t") return "\t"
    if (ch == "r") return "\r"
    return ch
}
function parse_tokens(raw,    i, n, ch, next_ch) {
    tcount = 0
    tok_buf = ""
    tok_active = 0
    tok_quote = ""
    i = 1
    n = length(raw)
    while (i <= n) {
        ch = substr(raw, i, 1)
        if (tok_quote == "\047") {
            if (ch == "\047") {
                tok_quote = ""
                i++
                continue
            }
            tok_buf = tok_buf ch
            tok_active = 1
            i++
            continue
        }
        if (ch == "\\") {
            if (i == n) {
                i++
                continue
            }
            next_ch = substr(raw, i + 1, 1)
            tok_buf = tok_buf decode_escape(next_ch)
            tok_active = 1
            i += 2
            continue
        }
        if (tok_quote == "\"") {
            if (ch == "\"") {
                tok_quote = ""
                i++
                continue
            }
            tok_buf = tok_buf ch
            tok_active = 1
            i++
            continue
        }
        if (ch == "\"" || ch == "\047") {
            tok_quote = ch
            tok_active = 1
            i++
            continue
        }
        if (ch ~ /[[:space:]]/) {
            if (tok_active) {
                tokens[++tcount] = tok_buf
                tok_buf = ""
                tok_active = 0
            }
            i++
            continue
        }
        tok_buf = tok_buf ch
        tok_active = 1
        i++
    }
    if (tok_quote != "") return 0
    if (tok_active) tokens[++tcount] = tok_buf
    return 1
}
function process_line(logical,    eq, key, kind, k, count, words, j) {
    sub(/^[ \t]+/, "", logical)
    sub(/^export[ \t]+/, "", logical)
    eq = index(logical, "=")
    if (eq == 0) return
    key = substr(logical, 1, eq - 1)
    sub(/[ \t]+$/, "", key)
    if (key !~ /^(RUSTFS_VOLUMES|MINIO_VOLUMES|RUSTFS_TARGET_STORE_DIR|RUSTFS_OBS_LOG_DIRECTORY|RUSTFS_KMS_KEY_DIR|RUSTFS_TLS_PUBLISH_DIR|RUSTFS_KMS_BACKUP_DIR|RUSTFS_RUNTIME_DIAL9_OUTPUT_DIR|(RUSTFS|MINIO)_[A-Z0-9_]*_QUEUE_DIR(_[A-Z0-9_]+)?)$/) return
    kind = (key == "RUSTFS_VOLUMES" || key == "MINIO_VOLUMES") ? "volumes" : "path"
    if (!parse_tokens(substr(logical, eq + 1))) return
    if (kind == "volumes") {
        for (k = 1; k <= tcount; k++) {
            count = split(tokens[k], words, /[[:space:]]+/)
            for (j = 1; j <= count; j++) {
                if (words[j] == "") continue
                if (words[j] ~ /^https?:\/\//) emit_token(words[j], 1)
                else if (substr(words[j], 1, 1) == "/") emit_token(words[j], 0)
            }
        }
    } else {
        if (tcount != 1) return
        emit_token(tokens[1], 0)
    }
}
{
    raw = $0
    sub(/\r$/, "", raw)
    if (continuing) {
        if (quote == "" || pending ~ /[ \t]$/) sub(/^[ \t]+/, "", raw)
    } else if (quote == "" && pending == "") {
        trimmed = raw
        sub(/^[ \t]+/, "", trimmed)
        if (trimmed == "" || trimmed ~ /^[#;]/) next
    }
    continuing = 0
    i = 1
    n = length(raw)
    while (i <= n) {
        ch = substr(raw, i, 1)
        if (quote == "\047") {
            pending = pending ch
            if (ch == "\047") quote = ""
            i++
            continue
        }
        if (ch == "\\") {
            if (i == n) {
                if (quote != "\"" && pending !~ /[ \t=]$/) pending = pending " "
                continuing = 1
                i++
                continue
            }
            pending = pending substr(raw, i, 2)
            i += 2
            continue
        }
        if (quote == "\"") {
            pending = pending ch
            if (ch == "\"") quote = ""
            i++
            continue
        }
        if (ch == "\"" || ch == "\047") {
            quote = ch
            pending = pending ch
            i++
            continue
        }
        pending = pending ch
        i++
    }
    if (continuing) next
    if (quote != "") {
        pending = pending "\n"
        next
    }
    process_line(pending)
    pending = ""
}
END {
    if (pending != "" && quote == "") process_line(pending)
}
' /etc/default/rustfs) || parse_failed=1
if [ "$parse_failed" -eq 0 ] && [ -n "$configured_paths" ]; then
    if ! configured_paths=$(printf '%s\n' "$configured_paths" | LC_ALL=C sort -u); then
        echo "warning: failed to sort /etc/default/rustfs paths; keeping existing systemd path drop-in" >&2
        configured_paths=
        parse_failed=1
    fi
fi
if [ "$parse_failed" -ne 0 ]; then
    echo "warning: failed to parse /etc/default/rustfs; keeping existing systemd path drop-in" >&2
    configured_paths=
fi
if [ -n "$configured_paths" ]; then
    write_paths=
    while IFS= read -r path; do
        [ -n "$path" ] || continue
        write_paths="$write_paths $path"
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
            while IFS= read -r path; do
                [ -n "$path" ] || continue
                printf 'ReadWritePaths=%s\n' "$path"
            done <<EOF
$configured_paths
EOF
        } > "$dropin_tmp"
        mv -f "$dropin_tmp" "$dropin_file"
    fi
elif [ "$parse_failed" -eq 0 ] && [ -f "$dropin_file" ] && [ ! -L "$dropin_file" ] && [ ! -L "$dropin_dir" ] && grep -Fq "$dropin_marker" "$dropin_file"; then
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
