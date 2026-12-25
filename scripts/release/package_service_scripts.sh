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

reload_changed_unit() {
    if [ ! -d /run/systemd/system ]; then
        return 0
    fi
    if [ -f "$unit_state" ]; then
        before=$(cat "$unit_state")
        after=$(unit_fingerprint)
        if [ "$before" != "$after" ]; then
            systemctl daemon-reload
        fi
        rm -f "$unit_state"
    elif [ "$(systemctl show -p NeedDaemonReload --value rustfs.service 2>/dev/null || true)" = yes ]; then
        # A manual reconfigure or a retry can run without the pre-install hook.
        systemctl daemon-reload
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
  after-install)
    printf '%s\n' '#!/bin/sh' 'set -e'
    emit_unit_reload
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
    0|remove|purge|disappear|deconfigure) ;;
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
    echo "usage: $0 {before-install|after-install|before-remove|after-remove|rpm-before-install|rpm-before-upgrade|rpm-posttrans}" >&2
    exit 2
    ;;
esac
