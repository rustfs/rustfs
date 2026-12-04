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
mkdir -p /opt/rustfs /data/rustfs /var/log/rustfs
chown rustfs:rustfs /opt/rustfs /data/rustfs /var/log/rustfs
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
            was_active=false
            if [ -f "$marker" ]; then
                was_active=true
            fi
            if [ "$was_active" = true ] || [ "$legacy_upgrade" = true ]; then
                rm -f "$marker"
                bridge_dir=""
                bridge_stop=""
                bridge_pid=""
                if [ "$was_active" = true ] && [ -x /usr/bin/rustfs ]; then
                    bridge_dir="/run/rustfs-upgrade-bridge.$$"
                    bridge_ready="${bridge_dir}/ready"
                    bridge_stop="${bridge_dir}/stop"
                    if mkdir -m 0755 -p "$bridge_dir" 2>/dev/null && [ -d "$bridge_dir" ]; then
                        chown rustfs:rustfs "$bridge_dir" 2>/dev/null || true
                        if command -v runuser > /dev/null 2>&1; then
                            runuser -u rustfs -- /usr/bin/rustfs __upgrade-socket-bridge \
                                --ready-file "$bridge_ready" \
                                --stop-file "$bridge_stop" \
                                --cleanup-dir "$bridge_dir" \
                                </dev/null >/dev/null 2>&1 &
                            bridge_pid=$!
                        elif command -v su > /dev/null 2>&1; then
                            su -s /bin/sh rustfs -c "/usr/bin/rustfs __upgrade-socket-bridge --ready-file '$bridge_ready' --stop-file '$bridge_stop' --cleanup-dir '$bridge_dir'" \
                                </dev/null >/dev/null 2>&1 &
                            bridge_pid=$!
                        fi
                        if [ -n "$bridge_pid" ]; then
                            bridge_tries=0
                            while [ ! -f "$bridge_ready" ] && [ "$bridge_tries" -lt 100 ]; do
                                if ! kill -0 "$bridge_pid" 2>/dev/null; then
                                    break
                                fi
                                sleep 0.02 2>/dev/null || break
                                bridge_tries=$((bridge_tries + 1))
                            done
                        fi
                    fi
                fi
                restart_rc=0
                if command -v deb-systemd-invoke > /dev/null 2>&1; then
                    deb-systemd-invoke restart rustfs.service || restart_rc=$?
                else
                    systemctl restart rustfs.service || restart_rc=$?
                fi
                if [ -n "$bridge_stop" ] && [ -d "$bridge_dir" ]; then
                    : > "$bridge_stop" 2>/dev/null || true
                    if [ -n "$bridge_pid" ]; then
                        bridge_wait=0
                        while kill -0 "$bridge_pid" 2>/dev/null && [ "$bridge_wait" -lt 10 ]; do
                            sleep 0.02 2>/dev/null || break
                            bridge_wait=$((bridge_wait + 1))
                        done
                        if ! kill -0 "$bridge_pid" 2>/dev/null; then
                            rm -rf "$bridge_dir" 2>/dev/null || true
                        fi
                    else
                        rm -rf "$bridge_dir" 2>/dev/null || true
                    fi
                fi
                if [ "$restart_rc" -ne 0 ]; then
                    exit "$restart_rc"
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
