#!/usr/bin/env bash

set -euo pipefail

emit_unit_state() {
    cat <<'SCRIPT'
unit_state=/run/rustfs-package-unit-before

unit_fingerprint() {
    unit=/lib/systemd/system/rustfs.service
    if [ -f "$unit" ]; then
        sha256sum "$unit"
    else
        printf '%s\n' missing
    fi
}
SCRIPT
}

emit_unit_snapshot() {
    emit_unit_state
    cat <<'SCRIPT'

snapshot_unit() (
    if [ -d /run/systemd/system ]; then
        umask 077
        unit_fingerprint > "$unit_state"
    fi
)
SCRIPT
}

emit_unit_reload() {
    emit_unit_state
    cat <<'SCRIPT'

dropin_dir=/etc/systemd/system/rustfs.service.d
dropin_file=$dropin_dir/10-rustfs-package-paths.conf
dropin_marker='# Managed by rustfs package postinst for existing configuration paths.'

# A drop-in change requires the same reload as a unit change. Retain the
# marker until a successful reload, even if a package hook is retried.
mark_unit_changed() (
    if [ -d /run/systemd/system ]; then
        umask 077
        printf '%s\n' changed > "$unit_state"
    fi
)

reload_changed_unit() {
    if [ ! -d /run/systemd/system ]; then
        return 0
    fi
    if [ -f "$unit_state" ]; then
        before=$(cat "$unit_state")
        after=$(unit_fingerprint)
        if [ "$before" != "$after" ] || [ "${require_parse:-0}" -eq 1 ]; then
            systemctl daemon-reload
        fi
        rm -f "$unit_state"
    else
        # A manual reconfigure or a retry can run without the pre-install hook.
        if [ "${require_parse:-0}" -eq 1 ]; then
            need_reload=$(systemctl show -p NeedDaemonReload --value rustfs.service)
            case $need_reload in
                yes|no) ;;
                *) echo "error: unable to determine whether systemd needs a reload" >&2; return 1 ;;
            esac
        else
            need_reload=$(systemctl show -p NeedDaemonReload --value rustfs.service 2>/dev/null || true)
        fi
        if [ "$need_reload" = yes ]; then
            systemctl daemon-reload
        fi
    fi
}
SCRIPT
}

case ${1:-} in
  before-install|rpm-before-install|rpm-before-upgrade)
    cat <<'SCRIPT'
#!/bin/sh
set -e
SCRIPT
    if [[ "$1" == before-install ]]; then
        cat <<'SCRIPT'
case ${1:-} in
    install|upgrade) ;;
    *) exit 0 ;;
esac
SCRIPT
    fi
    emit_unit_snapshot
    cat <<'SCRIPT'
if [ -e /usr/local/bin/rustfs ] || [ -L /usr/local/bin/rustfs ]; then
    echo "The script-installed RustFS binary still exists. Remove that installation without purging data before installing the package." >&2
    exit 1
fi
for override in /etc/systemd/system/rustfs.service /run/systemd/system/rustfs.service; do
    if { [ -e "$override" ] || [ -L "$override" ]; } && ! [ "$override" -ef /dev/null ]; then
        echo "The unit $override shadows the packaged RustFS service. Move package-specific overrides to a drop-in before installing." >&2
        exit 1
    fi
done
snapshot_unit
SCRIPT
    case "$1" in
      rpm-before-install)
        echo 'rm -f /run/rustfs-package-upgrade-was-active'
        ;;
      rpm-before-upgrade)
        cat <<'SCRIPT'
marker=/run/rustfs-package-upgrade-was-active
rm -f "$marker"
if [ -d /run/systemd/system ] && systemctl is-active --quiet rustfs; then
    touch "$marker"
fi
SCRIPT
        ;;
    esac
    ;;
  after-install|refresh-paths)
    printf '%s\n' '#!/bin/sh' 'set -e'
    emit_unit_reload
    if [[ "$1" == after-install ]]; then
    cat <<'SCRIPT'
if ! getent passwd rustfs > /dev/null 2>&1; then
    useradd -r -s /bin/false -d /opt/rustfs rustfs
fi
mkdir -p /opt/rustfs /data/rustfs /var/log/rustfs /var/lib/rustfs
chown rustfs:rustfs /opt/rustfs /data/rustfs /var/log/rustfs /var/lib/rustfs
if [ -f /etc/default/rustfs ] && [ ! -L /etc/default/rustfs ]; then
    chown root:rustfs /etc/default/rustfs
    chmod 660 /etc/default/rustfs
fi
SCRIPT
    else
    cat <<'SCRIPT'
if [ "$#" -gt 0 ]; then
    if [ "$#" -eq 1 ] && { [ "$1" = -h ] || [ "$1" = --help ]; }; then
        echo "Usage: refresh-systemd-paths"
        exit 0
    fi
    echo "Usage: refresh-systemd-paths" >&2
    exit 2
fi
if [ "$(id -u)" -ne 0 ]; then
    echo "error: run this command as root" >&2
    exit 1
fi
if [ ! -f /etc/default/rustfs ] || [ -L /etc/default/rustfs ]; then
    echo "error: /etc/default/rustfs must be a regular, non-symlink file" >&2
    exit 1
fi
if [ ! -d /run/systemd/system ]; then
    echo "error: systemd is not running" >&2
    exit 1
fi
if [ -L "$dropin_dir" ] || { [ -e "$dropin_dir" ] && [ ! -d "$dropin_dir" ]; } ||
    [ -L "$dropin_file" ] || { [ -e "$dropin_file" ] && [ ! -f "$dropin_file" ]; }; then
    echo "error: unsafe systemd drop-in path: $dropin_file" >&2
    exit 1
fi
if [ -f "$dropin_file" ]; then
    IFS= read -r first_line < "$dropin_file" || first_line=
    if [ "$first_line" != "$dropin_marker" ]; then
        echo "error: refusing to replace unmanaged systemd drop-in: $dropin_file" >&2
        exit 1
    fi
fi
exec 9< /etc/default/rustfs
if ! flock -s -w 30 9; then
    echo "error: unable to lock /etc/default/rustfs for reading" >&2
    exit 1
fi
if [ -L /etc/default/rustfs ] ||
    { [ -e /proc/self/fd/9 ] && ! [ /etc/default/rustfs -ef /proc/self/fd/9 ]; }; then
    echo "error: configuration file changed while acquiring its lock; retry" >&2
    exit 1
fi
require_parse=1
SCRIPT
    fi
    cat <<'SCRIPT'
input_snapshot=
filtered_paths_file=
path_check_cache=
dropin_tmp=
cleanup_path_temp() {
    if [ -n "${input_snapshot:-}" ]; then rm -rf "$input_snapshot"; fi
    if [ -n "${filtered_paths_file:-}" ]; then rm -rf "$filtered_paths_file"; fi
    if [ -n "${path_check_cache:-}" ]; then rm -rf "$path_check_cache"; fi
    if [ -n "${dropin_tmp:-}" ]; then rm -f "$dropin_tmp"; fi
    input_snapshot=
    filtered_paths_file=
    path_check_cache=
    dropin_tmp=
}
trap cleanup_path_temp EXIT
trap 'cleanup_path_temp; trap - HUP; kill -s HUP $$' HUP
trap 'cleanup_path_temp; trap - INT; kill -s INT $$' INT
trap 'cleanup_path_temp; trap - TERM; kill -s TERM $$' TERM
path_has_symlink_component() {
    path=$1
    symlinks_only=${2:-0}
    prefix=
    rest=${path#/}
    while [ -n "$rest" ]; do
        case $rest in
            */*) component=${rest%%/*}; rest=${rest#*/} ;;
            *) component=$rest; rest= ;;
        esac
        [ -n "$component" ] || continue
        prefix="$prefix/$component"
        if [ "$symlinks_only" -eq 0 ] && [ -n "$rest" ] && [ -n "${path_check_cache:-}" ] && [ -e "$path_check_cache$prefix" ]; then
            continue
        fi
        if [ -L "$prefix" ]; then
            return 0
        fi
        if [ ! -e "$prefix" ]; then
            return 1
        fi
        if [ "$symlinks_only" -eq 1 ]; then
            continue
        fi
        if [ -z "$rest" ]; then
            continue
        fi
        metadata=$(stat -c '%u %a' "$prefix" 2>/dev/null) || metadata=$(stat -f '%u %Lp' "$prefix" 2>/dev/null) || return 0
        owner=${metadata%% *}
        mode=${metadata#* }
        [ "$owner" = 0 ] || return 0
        last_two=$mode
        while [ "${#last_two}" -gt 2 ]; do last_two=${last_two#?}; done
        group_digit=${last_two%?}
        other_digit=${last_two#?}
        case "2367" in
            *"$group_digit"*) return 0 ;;
            *"$other_digit"*) return 0 ;;
        esac
        if [ -n "${path_check_cache:-}" ]; then
            mkdir -p "$path_check_cache$prefix" 2>/dev/null || true
        fi
    done
    return 1
}
if [ -f /etc/default/rustfs ] && [ ! -L /etc/default/rustfs ]; then
parse_failed=0
configured_paths=
if input_snapshot=$(mktemp -d "${TMPDIR:-/tmp}/rustfs-input.XXXXXX" 2>/dev/null); then
    # POSIX sh only reports the last pipeline status. Check each input stage
    # before allowing awk to publish any part of the configuration.
    # Count raw bytes before CRLF normalization, including a possible extra
    # byte from head. Never parse a truncated configuration.
    if [ "${require_parse:-0}" -eq 1 ]; then
        head -c 1048577 <&9 > "$input_snapshot/raw" || parse_failed=1
    else
        head -c 1048577 /etc/default/rustfs > "$input_snapshot/raw" || parse_failed=1
    fi
    if [ "$parse_failed" -ne 0 ] ||
        ! input_bytes=$(wc -c < "$input_snapshot/raw") ||
        ! [ "$input_bytes" -le 1048576 ] ||
        ! LC_ALL=C tr '\000' '\037' < "$input_snapshot/raw" > "$input_snapshot/text"; then
        parse_failed=1
    fi
else
    input_snapshot=
    parse_failed=1
fi
if [ "$parse_failed" -eq 0 ]; then
configured_paths=$(LC_ALL=C awk -v strict_refresh="${require_parse:-0}" '
BEGIN {
    MAX_PATHS = 10000
    MAX_RANGES = 8
    MAX_PATH_LEN = 4096
    MAX_LINE_LEN = 65536
    MAX_PENDING_LEN = 65536
    MAX_CONTINUATIONS = 32
    MAX_TOKEN_LEN = 4096
    MAX_TOKEN_CHUNKS = 128
    MAX_TOKENS = 10000
    MAX_WORDS = 10000
    MAX_EXPANSIONS = MAX_PATHS * 10
    budget = MAX_PATHS
    pending = ""
    quote = ""
    continuing = 0
    continuations = 0
    token_total = 0
    word_total = 0
    expansion_total = 0
    parse_fatal = 0
}
function normalize_path(path) {
    gsub(/\/+/, "/", path)
    while (length(path) > 1 && substr(path, length(path), 1) == "/") {
        path = substr(path, 1, length(path) - 1)
    }
    return path
}
function is_protected_path(path) {
    if (path ~ /^\/(usr|home|root|proc|sys|dev|boot|run|bin|sbin|efi|snap|nix|sysroot|ostree)(\/|$)/) return 1
    if (path ~ /^\/lib[^\/]*(\/|$)/) return 1
    if (path ~ /^\/(var|tmp)(\/|$)/) return 1
    if (path ~ /^\/var\/(tmp|run|lock|lib|log|spool|cache|backups)(\/|$)/) return 1
    if (path ~ /^\/etc(\/|$)/) return 1
    if (path ~ /^\/(opt|srv|mnt|media)$/) return 1
    return 0
}
function base_writable(path) {
    return path ~ /^\/(data\/rustfs|opt\/rustfs|var\/lib\/rustfs|var\/log\/rustfs)(\/|$)/ || path == "/etc/default/rustfs"
}
function valid_path(path,    n, parts, i, comp) {
    if (path == "" || path == "/" || substr(path, 1, 1) != "/") return 0
    if (length(path) > MAX_PATH_LEN) return 0
    if (path ~ /[\001-\037\177]/) return 0
    if (index(path, "\\") > 0 || index(path, "\"") > 0) return 0
    if (path ~ /\/\//) return 0
    if (is_protected_path(path) && !(strict_refresh && base_writable(path))) return 0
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
    if (tmp_n >= MAX_PATHS) {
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
    if (path in expanded_patterns) return 1
    if (budget <= 0) return 0
    if (expansion_total + count > MAX_EXPANSIONS) return 0
    expansion_total += count
    expanded_patterns[path] = 1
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
        print p
    }
    for (p in token_seen) seen[p] = 1
    budget -= new_count
    return 1
}
function emit_literal_path(token,    path) {
    if (length(token) > MAX_PATH_LEN) return 0
    path = normalize_path(token)
    if (!valid_path(path)) return 0
    if (path in seen) return 1
    if (budget <= 0) return 0
    seen[path] = 1
    printed[path] = 1
    print path
    budget--
    return 1
}
function decode_escape(ch) {
    if (ch == "n") return "\n"
    if (ch == "t") return "\t"
    if (ch == "r") return "\r"
    return ch
}
function token_piece(piece,    plen) {
    if (parse_fatal || piece == "") return 1
    plen = length(piece)
    if (tok_len + plen > MAX_TOKEN_LEN || tok_chunks >= MAX_TOKEN_CHUNKS) {
        parse_fatal = 1
        return 0
    }
    tok_buf = tok_buf piece
    tok_len += plen
    tok_chunks++
    tok_active = 1
    return 1
}
function parse_tokens(raw,    i, n, ch, next_ch, j, c) {
    tcount = 0
    tok_buf = ""
    tok_len = 0
    tok_chunks = 0
    tok_active = 0
    tok_quote = ""
    i = 1
    n = length(raw)
    while (i <= n) {
        if (parse_fatal) return 0
        ch = substr(raw, i, 1)
        if (tok_quote == "\047") {
            if (ch == "\047") {
                tok_quote = ""
                i++
                continue
            }
            j = i
            while (j <= n && substr(raw, j, 1) != "\047") j++
            if (!token_piece(substr(raw, i, j - i))) return 0
            i = j
            continue
        }
        if (ch == "\\") {
            if (i == n) {
                i++
                continue
            }
            next_ch = substr(raw, i + 1, 1)
            if (!token_piece(decode_escape(next_ch))) return 0
            i += 2
            continue
        }
        if (tok_quote == "\"") {
            if (ch == "\"") {
                tok_quote = ""
                i++
                continue
            }
            j = i
            while (j <= n) {
                c = substr(raw, j, 1)
                if (c == "\"" || c == "\\") break
                j++
            }
            if (!token_piece(substr(raw, i, j - i))) return 0
            i = j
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
                if (tcount >= MAX_TOKENS || token_total >= MAX_TOKENS) {
                    parse_fatal = 1
                    return 0
                }
                tokens[++tcount] = tok_buf
                token_total++
                tok_buf = ""
                tok_len = 0
                tok_chunks = 0
                tok_active = 0
            }
            i++
            continue
        }
        j = i + 1
        while (j <= n) {
            c = substr(raw, j, 1)
            if (c == "\\" || c == "\"" || c == "\047" || c ~ /[[:space:]]/) break
            j++
        }
        if (!token_piece(substr(raw, i, j - i))) return 0
        i = j
    }
    if (tok_quote != "") return 0
    if (tok_active) {
        if (tcount >= MAX_TOKENS || token_total >= MAX_TOKENS) {
            parse_fatal = 1
            return 0
        }
        tokens[++tcount] = tok_buf
        token_total++
    }
    return 1
}
function process_assignment(key, raw,    kind, k, count, words, j, word, accepted, relative_path) {
    kind = (key == "RUSTFS_VOLUMES" || key == "MINIO_VOLUMES") ? "volumes" : "path"
    if (!parse_tokens(raw)) {
        if (strict_refresh) parse_fatal = 1
        return
    }
    if (kind == "volumes") {
        for (k = 1; k <= tcount; k++) {
            count = split(tokens[k], words, /[[:space:]]+/)
            for (j = 1; j <= count; j++) {
                word = words[j]
                if (word == "") continue
                if (++word_total > MAX_WORDS) {
                    parse_fatal = 1
                    return
                }
                if (word ~ /^https?:\/\//) accepted = emit_token(word, 1)
                else if (substr(word, 1, 1) == "/") accepted = emit_token(word, 0)
                else {
                    accepted = (word !~ /(^|\/)\.\.(\/|$)/ && word !~ /:\/\//)
                    if (strict_refresh && accepted) {
                        relative_path = "/opt/rustfs/" word
                        while (gsub(/\/\.\//, "/", relative_path)) {}
                        sub(/\/\.$/, "", relative_path)
                        accepted = emit_token(relative_path, 0)
                    }
                }
                if (strict_refresh && !accepted) parse_fatal = 1
            }
        }
    } else {
        if (tcount == 0 || (tcount == 1 && tokens[1] == "")) return
        if (tcount != 1 || !emit_literal_path(tokens[1])) {
            if (strict_refresh) parse_fatal = 1
        }
    }
}
function process_line(logical,    eq, key) {
    sub(/^[ \t]+/, "", logical)
    sub(/^export[ \t]+/, "", logical)
    eq = index(logical, "=")
    if (eq == 0) return
    key = substr(logical, 1, eq - 1)
    sub(/[ \t]+$/, "", key)
    if (key !~ /^(RUSTFS_CONFIG_FILE|RUSTFS_VOLUMES|MINIO_VOLUMES|RUSTFS_TARGET_STORE_DIR|RUSTFS_OBS_LOG_DIRECTORY|RUSTFS_KMS_KEY_DIR|RUSTFS_TLS_PUBLISH_DIR|RUSTFS_KMS_BACKUP_DIR|RUSTFS_RUNTIME_DIAL9_OUTPUT_DIR|(RUSTFS|MINIO)_[A-Z0-9_]*_QUEUE_DIR(_[A-Z0-9_]+)?)$/) return
    if (strict_refresh) {
        if (!(key in saved_values)) saved_keys[++saved_count] = key
        saved_values[key] = substr(logical, eq + 1)
    } else {
        process_assignment(key, substr(logical, eq + 1))
    }
}
{
    if (index($0, "\037") > 0 || length($0) > MAX_LINE_LEN) {
        parse_fatal = 1
        exit 2
    }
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
    keep_len = n
    while (i <= n) {
        ch = substr(raw, i, 1)
        if (quote == "\047") {
            if (ch == "\047") quote = ""
            i++
            continue
        }
        if (ch == "\\") {
            if (i == n) {
                keep_len = n - 1
                continuing = 1
                i++
                break
            }
            i += 2
            continue
        }
        if (quote == "\"") {
            if (ch == "\"") quote = ""
            i++
            continue
        }
        if (ch == "\"" || ch == "\047") {
            quote = ch
            i++
            continue
        }
        i++
    }
    if (keep_len > 0) pending = pending substr(raw, 1, keep_len)
    if (length(pending) > MAX_PENDING_LEN) {
        parse_fatal = 1
        exit 2
    }
    if (continuing || quote != "") {
        continuations++
        if (continuations > MAX_CONTINUATIONS) {
            parse_fatal = 1
            exit 2
        }
        if (!continuing) pending = pending "\n"
        else if (quote != "\"" && pending !~ /[ \t=]$/) pending = pending " "
        if (length(pending) > MAX_PENDING_LEN) {
            parse_fatal = 1
            exit 2
        }
        next
    }
    continuations = 0
    process_line(pending)
    if (parse_fatal) exit 2
    pending = ""
}
END {
    if (parse_fatal || quote != "") exit 2
    if (pending != "") {
        process_line(pending)
        if (parse_fatal) exit 2
    }
    if (strict_refresh) {
        for (saved_i = 1; saved_i <= saved_count; saved_i++) {
            key = saved_keys[saved_i]
            if (key == "MINIO_VOLUMES" && ("RUSTFS_VOLUMES" in saved_values)) continue
            process_assignment(key, saved_values[key])
            if (parse_fatal) exit 2
        }
    }
}
' < "$input_snapshot/text") || parse_failed=1
fi
cleanup_path_temp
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
    if [ "${require_parse:-0}" -eq 1 ]; then exit 1; fi
fi
if [ "$parse_failed" -eq 0 ] && [ -n "$configured_paths" ]; then
    filtered_paths_file=$(mktemp "${TMPDIR:-/tmp}/rustfs-paths.XXXXXX")
    path_check_cache=$(mktemp -d "${TMPDIR:-/tmp}/rustfs-path-cache.XXXXXX")
    while IFS= read -r path; do
        [ -n "$path" ] || continue
        base_path=0
        case $path in
            /data/rustfs|/data/rustfs/*|/opt/rustfs|/opt/rustfs/*|/var/lib/rustfs|/var/lib/rustfs/*|/var/log/rustfs|/var/log/rustfs/*|/etc/default/rustfs) base_path=1 ;;
        esac
        if [ "$base_path" -eq 1 ] && [ "${require_parse:-0}" -ne 1 ]; then continue; fi
        if path_has_symlink_component "$path" "$base_path"; then
            echo "warning: ignoring configured path with unsafe or symlinked component: $path" >&2
            if [ "${require_parse:-0}" -eq 1 ]; then exit 1; fi
            continue
        fi
        if [ "$base_path" -eq 1 ]; then continue; fi
        printf '%s\n' "$path" >> "$filtered_paths_file"
    done <<EOF
$configured_paths
EOF
    configured_paths=$(cat "$filtered_paths_file")
    cleanup_path_temp
fi
if [ "${require_parse:-0}" -eq 1 ] && {
    [ -L /etc/default/rustfs ] ||
    { [ -e /proc/self/fd/9 ] && ! [ /etc/default/rustfs -ef /proc/self/fd/9 ]; }
}; then
    echo "error: configuration file changed during refresh; retry" >&2
    exit 1
fi
dropin_managed=0
if [ -f "$dropin_file" ] && [ ! -L "$dropin_file" ] && [ ! -L "$dropin_dir" ]; then
    IFS= read -r first_line < "$dropin_file" || first_line=
    if [ "$first_line" != "$dropin_marker" ]; then
        echo "warning: refusing to replace unmanaged systemd drop-in: $dropin_file" >&2
        if [ "${require_parse:-0}" -eq 1 ]; then exit 1; fi
        configured_paths=
        parse_failed=1
    else
        dropin_managed=1
    fi
fi
if [ -n "$configured_paths" ]; then
    if [ ! -L "$dropin_dir" ] && { [ ! -e "$dropin_dir" ] || [ -d "$dropin_dir" ]; } && [ ! -L "$dropin_file" ]; then
        mkdir -p "$dropin_dir"
        dropin_tmp=$(mktemp "${dropin_dir}/.10-rustfs-package-paths.conf.XXXXXX")
        chmod 0644 "$dropin_tmp"
        {
            printf '%s\n' "$dropin_marker"
            printf '[Service]\n'
            LC_ALL=C awk '
function quote_write_path(path) {
    if (path ~ /^[A-Za-z0-9._+@:={}\/-]+$/) return "-" path
    gsub(/%/, "%%", path)
    return "\"-" path "\""
}
{ if ($0 != "") print "ReadWritePaths=" quote_write_path($0) }
' <<EOF
$configured_paths
EOF
        } > "$dropin_tmp"
        if [ -f "$dropin_file" ] && cmp -s "$dropin_tmp" "$dropin_file"; then
            rm -f "$dropin_tmp"
        else
            mark_unit_changed
            if [ "$dropin_managed" -eq 1 ]; then
                mv -f "$dropin_tmp" "$dropin_file"
            else
                if ! ln -T "$dropin_tmp" "$dropin_file"; then
                    echo "error: unable to create systemd drop-in without replacing an existing file: $dropin_file" >&2
                    exit 1
                fi
                rm -f "$dropin_tmp"
            fi
        fi
        dropin_tmp=
    fi
elif [ "$parse_failed" -eq 0 ] && [ "$dropin_managed" -eq 1 ] && [ -f "$dropin_file" ] && [ ! -L "$dropin_file" ] && [ ! -L "$dropin_dir" ]; then
    mark_unit_changed
    rm -f "$dropin_file"
fi
fi
SCRIPT
    if [[ "$1" == refresh-paths ]]; then
        cat <<'SCRIPT'
reload_changed_unit
echo "RustFS systemd paths refreshed; restart rustfs.service to apply them."
SCRIPT
    else
    cat <<'SCRIPT'
if [ -d /run/systemd/system ]; then
    reload_changed_unit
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
                if command -v deb-systemd-invoke > /dev/null 2>&1; then
                    deb-systemd-invoke restart rustfs.service
                else
                    systemctl restart rustfs.service
                fi
                rm -f "$marker"
            fi
        fi
    fi
fi
SCRIPT
    fi
    ;;
  before-remove)
    printf '%s\n' '#!/bin/sh' 'set -e'
    emit_unit_snapshot
    cat <<'SCRIPT'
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
snapshot_unit
if [ -d /run/systemd/system ] && systemctl is-active --quiet rustfs; then
    systemctl stop rustfs
fi
SCRIPT
    ;;
  after-remove)
    printf '%s\n' '#!/bin/sh' 'set -e'
    emit_unit_reload
    cat <<'SCRIPT'
case ${1:-} in
    0|remove|purge)
        if [ -f "$dropin_file" ] && [ ! -L "$dropin_file" ] && [ ! -L "$dropin_dir" ]; then
            IFS= read -r first_line < "$dropin_file" || first_line=
            if [ "$first_line" = "$dropin_marker" ]; then
                mark_unit_changed
                rm -f "$dropin_file"
            fi
        fi
        ;;
    disappear|deconfigure) ;;
    *) exit 0 ;;
esac
reload_changed_unit
rm -f /run/rustfs-package-upgrade-was-active
SCRIPT
    ;;
  rpm-posttrans)
    cat <<'SCRIPT'
#!/bin/sh
set -e
marker=/run/rustfs-package-upgrade-was-active
if [ -f "$marker" ]; then
    if [ -d /run/systemd/system ]; then
        systemctl restart rustfs
    fi
    rm -f "$marker"
fi
SCRIPT
    ;;
  *)
    echo "usage: $0 {before-install|after-install|refresh-paths|before-remove|after-remove|rpm-before-install|rpm-before-upgrade|rpm-posttrans}" >&2
    exit 2
    ;;
esac
